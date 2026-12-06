using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

using Microsoft.VisualStudio.TestTools.UnitTesting;
using RabbitMQ.Client;

namespace PgOutput2Json.IntegrationTests.Outputs
{
    [TestClass]
    public class RabbitMqPublisherTest
    {
        private sealed record Received(string Body, string RoutingKey, string? Type, bool Persistent);

        /// <summary>
        /// Declares a topic exchange with one queue that gets everything, and returns a reader of that queue.
        /// </summary>
        private static async Task<(ConnectionFactory Factory, Func<Task<List<Received>>> ReadAsync, IAsyncDisposable Connection)> SetUpAsync(string name)
        {
            var container = await Containers.GetRabbitMqAsync();

            var factory = new ConnectionFactory { Uri = new Uri(container.GetConnectionString()) };

            var connection = await factory.CreateConnectionAsync();
            var channel = await connection.CreateChannelAsync();

            await channel.ExchangeDeclareAsync(name, ExchangeType.Topic, durable: true);
            await channel.QueueDeclareAsync($"{name}_q", durable: true, exclusive: false, autoDelete: false);
            await channel.QueueBindAsync($"{name}_q", name, "#");

            var received = new List<Received>();

            async Task<List<Received>> ReadAsync()
            {
                while (await channel.BasicGetAsync($"{name}_q", autoAck: true) is { } result)
                {
                    received.Add(new Received(Encoding.UTF8.GetString(result.Body.Span), result.RoutingKey, result.BasicProperties.Type, result.BasicProperties.Persistent));
                }

                return received.ToList();
            }

            return (factory, ReadAsync, connection);
        }

        [TestMethod]
        public async Task RabbitMq_should_publish_the_changes_with_the_table_as_type_and_routing_key()
        {
            var (factory, readAsync, connection) = await SetUpAsync("om_rabbit");

            await using var _ = connection;

            await MessageScenario.RunAsync("om_rabbit",
                builder => builder.UseRabbitMq(options =>
                {
                    options.ExchangeName = "om_rabbit";
                    options.ConnectionFactory = factory;
                }),
                async () => (await readAsync()).Select(m => m.Body).ToList());

            var received = await readAsync();

            // the routing key is the table and the partition, which is 0 without a partition count
            Assert.IsTrue(received.All(m => m.RoutingKey == "public.om_rabbit.0"), string.Join(" ", received.Select(m => m.RoutingKey)));
            Assert.IsTrue(received.All(m => m.Type == "public.om_rabbit"));
            Assert.IsTrue(received.All(m => m.Persistent));
        }

        [TestMethod]
        public async Task RabbitMq_should_route_by_the_partition_key_with_a_hash_that_does_not_change_between_runs()
        {
            // a partition count that puts the two rows of the scenario into different partitions
            var partitions = Enumerable.Range(2, 20).First(count => Partition("[1]", count) != Partition("[2]", count));

            var (factory, readAsync, connection) = await SetUpAsync("om_rabbit_p");

            await using var _ = connection;

            await MessageScenario.RunAsync("om_rabbit_p",
                builder => builder
                    .WithPartitionKeyFields("public.om_rabbit_p", "id")
                    .UseRabbitMq(options =>
                    {
                        options.ExchangeName = "om_rabbit_p";
                        options.ConnectionFactory = factory;
                        options.TablePartitionCounts["public.om_rabbit_p"] = partitions;
                        options.UsePersistentMessagesByDefault = false;
                    }),
                async () => (await readAsync()).Select(m => m.Body).ToList());

            var received = await readAsync();

            // every change of a row goes to the partition of its partition key

            CollectionAssert.AreEqual(
                new[] { Partition("[1]", partitions), Partition("[2]", partitions), Partition("[1]", partitions), Partition("[2]", partitions) }.Select(p => $"public.om_rabbit_p.{p}").ToArray(),
                received.Select(m => m.RoutingKey).ToArray());

            Assert.IsTrue(received.All(m => !m.Persistent));
        }

        /// <summary>
        /// A transaction of 500 rows of 100 KB is one batch with ConfirmOnTransactionBoundary, fifty times the batch size, and the
        /// broker blocks publishers (a memory alarm) while it is published. The client's rate limiter delayed messages
        /// once it held half its permits, so a later message could pass an earlier one, and failed the batch when it had
        /// none; the publisher now waits for the oldest confirm instead. Every row arrives once, in order, without errors.
        /// </summary>
        [TestMethod]
        public async Task Large_batch_should_wait_for_a_blocked_broker_in_order()
        {
            const string name = "om_rabbit_blocked";

            var (factory, readAsync, connection) = await SetUpAsync(name);

            await using var _ = connection;

            var rabbitMq = await Containers.GetRabbitMqAsync();

            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int PRIMARY KEY, v text);
                CREATE PUBLICATION {name}_pub FOR TABLE {name};");

            await Db.CreateSlotAsync($"{name}_slot");

            using var logs = new CollectingLoggerFactory();

            var builder = PgOutput2JsonBuilder.Create()
                .WithLoggerFactory(logs)
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications($"{name}_pub")
                .WithPgReplicationSlot($"{name}_slot")
                .UseRabbitMq(options =>
                {
                    options.ExchangeName = name;
                    options.ConnectionFactory = factory;
                })
                .WithBatchSize(10)
                .WithConfirmOnTransactionBoundary();

            List<int> Ids(List<Received> received) => received
                .Select(m => System.Text.Json.JsonDocument.Parse(m.Body).RootElement.GetProperty("r").GetProperty("id").GetInt32())
                .ToList();

            await using (new RunningListener(builder))
            {
                // the publisher is connected before the broker blocks it
                await Db.ExecuteAsync($"INSERT INTO {name} VALUES (0, 'v')");

                await Wait.UntilAsync(async () => (await readAsync()).Count >= 1, "the first row");

                try
                {
                    Assert.AreEqual(0, (await rabbitMq.ExecAsync(["rabbitmqctl", "set_vm_memory_high_watermark", "0"])).ExitCode);

                    // 100 KB rows: a blocked broker stops reading the socket, and the client's sends wait only once the
                    // socket's buffers are full
                    await Db.ExecuteAsync($"INSERT INTO {name} SELECT i, repeat('x', 100000) FROM generate_series(1, 500) i");

                    await Task.Delay(TimeSpan.FromSeconds(3));
                }
                finally
                {
                    Assert.AreEqual(0, (await rabbitMq.ExecAsync(["rabbitmqctl", "set_vm_memory_high_watermark", "0.4"])).ExitCode);
                }

                await Wait.UntilAsync(async () => Ids(await readAsync()).Contains(500), "the last row", 60);
            }

            CollectionAssert.AreEqual(Enumerable.Range(0, 501).ToList(), Ids(await readAsync()), logs.ToString());
            Assert.IsFalse(logs.Contains(Microsoft.Extensions.Logging.LogLevel.Error, ""), logs.ToString());
        }

        private static int Partition(string key, int count) => (MurmurHash2.Hash(key) & 0x7fffffff) % count;
    }
}
