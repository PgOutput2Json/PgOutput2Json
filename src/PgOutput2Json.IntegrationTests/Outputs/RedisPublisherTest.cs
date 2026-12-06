using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using Microsoft.VisualStudio.TestTools.UnitTesting;
using StackExchange.Redis;

using PgOutput2Json.Redis;

namespace PgOutput2Json.IntegrationTests.Outputs
{
    [TestClass]
    public class RedisPublisherTest
    {
        private static async Task<ConnectionMultiplexer> ConnectAsync()
        {
            return await ConnectionMultiplexer.ConnectAsync(await Containers.GetRedisConnectionStringAsync());
        }

        private static async Task<List<string>> ReadStreamAsync(IDatabase database, string stream)
        {
            return (await database.StreamRangeAsync(stream)).Select(entry => entry["m"].ToString()).ToList();
        }

        /// <summary>
        /// The connection of the publisher is killed while it publishes a large transaction. Nothing may reach the stream
        /// after the commands that failed, before their replay: a consumer that keeps a watermark (the highest position
        /// it has seen) would skip the replay and lose them. So the stream read with a watermark has every row.
        /// </summary>
        [TestMethod]
        public async Task Dropped_connection_should_leave_no_gap_in_the_stream()
        {
            const string name = "om_redis_drop";
            const int count = 100_000;

            using var redis = await ConnectAsync();

            var database = redis.GetDatabase();

            // CLIENT LIST and KILL need the admin mode
            var admin = ConfigurationOptions.Parse(redis.Configuration);

            admin.AllowAdmin = true;

            using var adminRedis = await ConnectionMultiplexer.ConnectAsync(admin);

            var server = adminRedis.GetServer(adminRedis.GetEndPoints()[0]);

            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int PRIMARY KEY, v text);
                CREATE PUBLICATION {name}_pub FOR TABLE {name};");

            await Db.CreateSlotAsync($"{name}_slot");

            var configuration = ConfigurationOptions.Parse(redis.Configuration);

            configuration.ClientName = name;

            using var logs = new CollectingLoggerFactory();

            var builder = PgOutput2JsonBuilder.Create()
                .WithLoggerFactory(logs)
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications($"{name}_pub")
                .WithPgReplicationSlot($"{name}_slot")
                .WithReconnectDelay(TimeSpan.FromMilliseconds(500))
                .UseRedis(options =>
                {
                    options.StreamName = name;
                    options.Redis = configuration;
                })
                .WithConfirmOnTransactionBoundary();

            await using (new RunningListener(builder))
            {
                // one transaction: one batch, published while the connection is killed
                await Db.ExecuteAsync($"INSERT INTO {name} SELECT i, 'v' FROM generate_series(1, {count}) i");

                await Wait.UntilAsync(async () => await database.StreamLengthAsync(name) > 0, "the first messages");

                for (var i = 0; i < 10; i++)
                {
                    var clients = (await server.ExecuteAsync("CLIENT", "LIST")).ToString()!
                        .Split('\n')
                        .Where(line => line.Contains($" name={name} "))
                        .Select(line => line.Split(' ')[0]["id=".Length..]);

                    foreach (var id in clients)
                    {
                        await server.ExecuteAsync("CLIENT", "KILL", "ID", id);
                    }

                    await Task.Delay(100);
                }

                // the stream gets the whole replay after the last failure: it ends with the last row
                await Wait.UntilAsync(async () => (await database.StreamRangeAsync(name, "-", "+", 1, Order.Descending)) is [var last]
                    && System.Text.Json.JsonDocument.Parse(last["m"].ToString()).RootElement.GetProperty("r").GetProperty("id").GetInt32() == count,
                    $"the last row ({logs})", 120);
            }

            var entries = await database.StreamRangeAsync(name);
            var ids = ReadWithWatermark(entries);

            Assert.AreEqual(count, ids.Count, $"a consumer with a watermark got {ids.Count} rows of {count}, from {entries.Length} messages: the stream has a gap");
            CollectionAssert.AreEqual(Enumerable.Range(1, count).ToList(), ids);
        }

        /// <summary>
        /// The ids of the rows a consumer applies that skips every message at or below the highest position it has seen.
        /// </summary>
        private static List<int> ReadWithWatermark(StreamEntry[] entries)
        {
            var ids = new List<int>();

            (ulong W, ulong N) watermark = (0, 0);

            foreach (var entry in entries)
            {
                using var json = System.Text.Json.JsonDocument.Parse(entry["m"].ToString());

                var position = (json.RootElement.GetProperty("w").GetUInt64(), json.RootElement.GetProperty("n").GetUInt64());

                if (position.CompareTo(watermark) <= 0) continue;

                watermark = position;

                ids.Add(json.RootElement.GetProperty("r").GetProperty("id").GetInt32());
            }

            return ids;
        }

        [TestMethod]
        public async Task Redis_should_add_the_changes_to_a_stream()
        {
            using var redis = await ConnectAsync();

            var database = redis.GetDatabase();

            await MessageScenario.RunAsync("om_redis",
                builder => builder.UseRedis(options =>
                {
                    options.StreamName = "om_redis";
                    options.Redis = ConfigurationOptions.Parse(redis.Configuration);
                }),
                () => ReadStreamAsync(database, "om_redis"));
        }

        [TestMethod]
        public async Task Redis_should_use_a_stream_per_table_and_partition()
        {
            // a partition count that puts the two rows of the scenario into different partitions
            var partitions = Enumerable.Range(2, 20).First(count => Partition("[1]", count) != Partition("[2]", count));

            using var redis = await ConnectAsync();

            var database = redis.GetDatabase();


            async Task<List<string>> ReadAsync()
            {
                var first = await ReadStreamAsync(database, $"om_redis_p:public.om_redis_p:{Partition("[1]", partitions)}");
                var second = await ReadStreamAsync(database, $"om_redis_p:public.om_redis_p:{Partition("[2]", partitions)}");

                // in the order of the scenario, if each stream has the changes of its row in order
                return first.Count == 2 && second.Count == 2 ? [first[0], second[0], first[1], second[1]] : [.. first, .. second];
            }

            await MessageScenario.RunAsync("om_redis_p",
                builder => builder.UseRedis(options =>
                {
                    options.StreamName = "om_redis_p";
                    options.StreamNameSuffix = StreamNameSuffix.TableNameAndPartition;
                    options.TablePartitionCounts["public.om_redis_p"] = partitions;
                    options.Redis = ConfigurationOptions.Parse(redis.Configuration);
                }),
                ReadAsync);
        }

        [TestMethod]
        public async Task Redis_should_publish_the_changes_to_a_channel_per_table()
        {
            using var redis = await ConnectAsync();

            var received = new ConcurrentQueue<string>();

            // the message queue delivers in order, a plain handler does not
            var queue = await redis.GetSubscriber().SubscribeAsync(RedisChannel.Literal("om_redis_c:public.om_redis_c"));

            queue.OnMessage(message => received.Enqueue(message.Message.ToString()));

            await MessageScenario.RunAsync("om_redis_c",
                builder => builder.UseRedis(options =>
                {
                    options.StreamName = "om_redis_c";
                    options.PublishMode = PublishMode.Channel;
                    options.StreamNameSuffix = StreamNameSuffix.TableName;
                    options.Redis = ConfigurationOptions.Parse(redis.Configuration);
                }),
                () => Task.FromResult(received.ToList()));
        }

        private static int Partition(string key, int count) => (MurmurHash2.Hash(key) & 0x7fffffff) % count;
    }
}
