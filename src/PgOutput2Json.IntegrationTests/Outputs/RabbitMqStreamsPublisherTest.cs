using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading.Tasks;

using Microsoft.Extensions.Logging;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace PgOutput2Json.IntegrationTests.Outputs
{
    [TestClass]
    public class RabbitMqStreamsPublisherTest
    {
        /// <summary>
        /// The broker advertises its own port, not the mapped one, so every connection goes through the resolver.
        /// </summary>
        private static StreamSystemConfig CreateConfig()
        {
            var endpoint = new IPEndPoint(IPAddress.Loopback, Containers.RabbitMqStreamPort);

            return new StreamSystemConfig
            {
                UserName = "rabbitmq",
                Password = "rabbitmq",
                Endpoints = [endpoint],
                AddressResolver = new AddressResolver(endpoint),
            };
        }

        [TestMethod]
        [DataRow("om_stream", false, "[1] [2] [1] [2]")]
        [DataRow("om_stream_t", true, "public.om_stream_t[1] public.om_stream_t[2] public.om_stream_t[1] public.om_stream_t[2]")]
        public async Task RabbitMq_stream_should_get_the_changes_with_the_key_as_the_message_id(string name, bool tableNameInKey, string expectedIds)
        {
            await Containers.GetRabbitMqAsync();

            var system = await StreamSystem.Create(CreateConfig());

            await system.CreateStream(new StreamSpec(name));

            var received = new ConcurrentQueue<(string Body, string? Id)>();

            var consumer = await Consumer.Create(new ConsumerConfig(system, name)
            {
                OffsetSpec = new OffsetTypeFirst(),
                MessageHandler = (_, _, _, message) =>
                {
                    received.Enqueue((Encoding.UTF8.GetString(message.Data.Contents), message.Properties.MessageId?.ToString()));

                    return Task.CompletedTask;
                },
            });

            try
            {
                await MessageScenario.RunAsync(name,
                    builder => builder.UseRabbitMqStreams(options =>
                    {
                        options.StreamName = name;
                        options.WriteTableNameToMessageKey = tableNameInKey;
                        options.StreamSystemConfig = CreateConfig();
                    }),
                    () => Task.FromResult(received.Select(m => m.Body).ToList()));

                Assert.AreEqual(expectedIds, string.Join(" ", received.Select(m => m.Id)));
            }
            finally
            {
                await consumer.Close();
                await system.Close();
            }
        }

        /// <summary>
        /// The ids of the rows in the stream, in its order.
        /// </summary>
        private static async Task<List<int>> ReadIdsAsync(StreamSystem system, string stream, int count)
        {
            var ids = new ConcurrentQueue<int>();

            var consumer = await Consumer.Create(new ConsumerConfig(system, stream)
            {
                OffsetSpec = new OffsetTypeFirst(),
                MessageHandler = (_, _, _, message) =>
                {
                    using var json = System.Text.Json.JsonDocument.Parse(message.Data.Contents);

                    ids.Enqueue(json.RootElement.GetProperty("r").GetProperty("id").GetInt32());

                    return Task.CompletedTask;
                },
            });

            try
            {
                await Wait.UntilAsync(() => ids.Count >= count, $"{count} messages in the stream", 60);
            }
            finally
            {
                await consumer.Close();
            }

            return ids.ToList();
        }

        /// <summary>
        /// The messages of a single stream go in lists, and the client takes a list only if it fits in a frame (1 MB by
        /// default) and has at most MaxInFlight (the batch size) messages. It logs a list it refuses and never sends it,
        /// so the batch failed on the confirm timeout, on every replay. Rows of 20 KB make lists of 100 too large; a
        /// batch size of 10 with ConfirmOnTransactionBoundary makes them too many.
        /// </summary>
        [TestMethod]
        [DataRow("om_wide", 20_000, 10_000, false)]
        [DataRow("om_few", 10, 10, true)]
        public async Task Lists_should_fit_in_a_frame_and_in_the_messages_in_flight(string name, int valueLength, int batchSize, bool confirmOnTransactionBoundary)
        {
            await Containers.GetRabbitMqAsync();

            var system = await StreamSystem.Create(CreateConfig());

            await system.CreateStream(new StreamSpec(name));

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
                .UseRabbitMqStreams(options =>
                {
                    options.StreamName = name;
                    options.StreamSystemConfig = CreateConfig();
                })
                .WithBatchSize(batchSize)
                .WithConfirmOnTransactionBoundary(confirmOnTransactionBoundary);

            try
            {
                await using (new RunningListener(builder))
                {
                    // one transaction
                    await Db.ExecuteAsync($"INSERT INTO {name} SELECT i, repeat('x', {valueLength}) FROM generate_series(1, 300) i");

                    CollectionAssert.AreEqual(Enumerable.Range(1, 300).ToList(), await ReadIdsAsync(system, name, 300));
                }

                Assert.IsFalse(logs.Contains(LogLevel.Error, ""), logs.ToString());
            }
            finally
            {
                await system.Close();
            }
        }

        /// <summary>
        /// A message that does not fit in a frame alone: the server would refuse it, the batch fails with an error that
        /// says so.
        /// </summary>
        [TestMethod]
        public async Task Message_larger_than_a_frame_should_fail_with_an_error_that_says_so()
        {
            const string name = "om_too_large";

            await Containers.GetRabbitMqAsync();

            var system = await StreamSystem.Create(CreateConfig());

            await system.CreateStream(new StreamSpec(name));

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
                .WithReconnectDelay(TimeSpan.FromMilliseconds(500))
                .UseRabbitMqStreams(options =>
                {
                    options.StreamName = name;
                    options.StreamSystemConfig = CreateConfig();
                    options.MaxFrameSize = 10_000;
                });

            try
            {
                await using (new RunningListener(builder))
                {
                    await Db.ExecuteAsync($"INSERT INTO {name} VALUES (1, repeat('x', 20000))");

                    await Wait.UntilAsync(() => logs.Contains(LogLevel.Error, "does not fit in a frame of the stream"), "the error", 30);
                }
            }
            finally
            {
                await system.Close();
            }
        }

        /// <summary>
        /// A listener writes rows 1 to 501 to an empty stream, then one on a slot that stayed at the start gets them
        /// again, and row 502. With deduplication it skips what the stream has (its last message), else publishes it again.
        /// </summary>
        [TestMethod]
        [DataRow("om_dedup", true, 502)]
        [DataRow("om_dedup_off", false, 1003)]
        public async Task Deduplication_should_skip_what_the_stream_has_after_a_restart(string name, bool deduplication, int expectedCount)
        {
            await Containers.GetRabbitMqAsync();

            var system = await StreamSystem.Create(CreateConfig());

            await system.CreateStream(new StreamSpec(name));

            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int PRIMARY KEY, v text);
                CREATE PUBLICATION {name}_pub FOR TABLE {name};");

            await Db.CreateSlotAsync($"{name}_slot");
            await Db.CreateSlotAsync($"{name}_replay_slot");

            PgOutput2JsonBuilder CreateBuilder(string slotName) => PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications($"{name}_pub")
                .WithPgReplicationSlot(slotName)
                .UseRabbitMqStreams(options =>
                {
                    options.StreamName = name;
                    options.StreamSystemConfig = CreateConfig();
                    options.UseDeduplication = deduplication;
                });

            try
            {
                await using (new RunningListener(CreateBuilder($"{name}_slot")))
                {
                    await Db.ExecuteAsync($"INSERT INTO {name} SELECT i, 'a' FROM generate_series(1, 500) i");
                    await Db.ExecuteAsync($"INSERT INTO {name} VALUES (501, 'b')");

                    await ReadIdsAsync(system, name, 501);
                }

                await Db.ExecuteAsync($"INSERT INTO {name} VALUES (502, 'c')");

                await using (new RunningListener(CreateBuilder($"{name}_replay_slot")))
                {
                    // 502 is last in the WAL, after any replayed row
                    await ReadIdsAsync(system, name, expectedCount);
                }

                var expected = deduplication
                    ? Enumerable.Range(1, 502)
                    : Enumerable.Range(1, 501).Concat(Enumerable.Range(1, 502));

                CollectionAssert.AreEqual(expected.ToList(), await ReadIdsAsync(system, name, expectedCount));
            }
            finally
            {
                await system.Close();
            }
        }

        /// <summary>
        /// Retention removes whole segments of the stream, never the one it writes to: the last message stays,
        /// so a restart finds it although the first messages are gone.
        /// </summary>
        [TestMethod]
        public async Task Deduplication_should_find_the_last_message_after_retention()
        {
            const string name = "om_dedup_ret";

            await Containers.GetRabbitMqAsync();

            var system = await StreamSystem.Create(CreateConfig());

            // segments of about 20 messages, and only two of them kept
            await system.CreateStream(new StreamSpec(name) { MaxSegmentSizeBytes = 5_000, MaxLengthBytes = 10_000 });

            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int PRIMARY KEY, v text);
                CREATE PUBLICATION {name}_pub FOR TABLE {name};");

            await Db.CreateSlotAsync($"{name}_slot");
            await Db.CreateSlotAsync($"{name}_replay_slot");

            using var logs = new CollectingLoggerFactory();

            PgOutput2JsonBuilder CreateBuilder(string slotName) => PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications($"{name}_pub")
                .WithPgReplicationSlot(slotName)
                .WithLoggerFactory(logs)
                .UseRabbitMqStreams(options =>
                {
                    options.StreamName = name;
                    options.StreamSystemConfig = CreateConfig();
                    options.LastPositionTimeout = System.TimeSpan.FromSeconds(10);
                    options.UseDeduplication = true;
                });

            // what is in the stream up to the given id: retention can remove the first ones while it is read
            async Task<List<int>> IdsUntilAsync(int lastId)
            {
                var ids = new ConcurrentQueue<int>();

                var consumer = await Consumer.Create(new ConsumerConfig(system, name)
                {
                    OffsetSpec = new OffsetTypeFirst(),
                    MessageHandler = (_, _, _, message) =>
                    {
                        using var json = System.Text.Json.JsonDocument.Parse(message.Data.Contents);

                        ids.Enqueue(json.RootElement.GetProperty("r").GetProperty("id").GetInt32());

                        return Task.CompletedTask;
                    },
                });

                try
                {
                    await Wait.UntilAsync(() => ids.Contains(lastId), $"{lastId} in the stream", 60);
                }
                catch (System.TimeoutException e)
                {
                    var stats = await system.StreamStats(name);

                    throw new System.TimeoutException($"{e.Message}; read {ids.Count}, the last {ids.LastOrDefault()}; the stream from {stats.FirstOffset()} to chunk {stats.CommittedChunkId()}{System.Environment.NewLine}{logs}", e);
                }
                finally
                {
                    await consumer.Close();
                }

                return ids.ToList();
            }

            try
            {
                await using (new RunningListener(CreateBuilder($"{name}_slot")))
                {
                    // one transaction each, so that the messages go in many chunks
                    for (var i = 1; i <= 500; i++) await Db.ExecuteAsync($"INSERT INTO {name} VALUES ({i}, 'a')");

                    // the slot moves once the stream confirmed them all. Reading the stream instead would race with
                    // retention, which removes the segments under a reader that is behind while the listener writes
                    var afterInserts = await Db.ScalarAsync<NpgsqlTypes.NpgsqlLogSequenceNumber>("SELECT pg_current_wal_insert_lsn()");

                    try
                    {
                        await Wait.UntilAsync(
                            async () => await Db.ScalarAsync<NpgsqlTypes.NpgsqlLogSequenceNumber>($"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '{name}_slot'") >= afterInserts,
                            "the slot to move", 60);
                    }
                    catch (System.TimeoutException e)
                    {
                        throw new System.TimeoutException($"{e.Message}{System.Environment.NewLine}{logs}", e);
                    }
                }

                var stats = await system.StreamStats(name);

                Assert.IsTrue(stats.FirstOffset() > 0, "retention removed nothing");

                await Db.ExecuteAsync($"INSERT INTO {name} VALUES (501, 'b')");

                await using (new RunningListener(CreateBuilder($"{name}_replay_slot")))
                {
                    await IdsUntilAsync(501);
                }

                // what retention left, then 501: nothing replayed
                var ids = await IdsUntilAsync(501);

                CollectionAssert.AreEqual(Enumerable.Range(ids[0], 502 - ids[0]).ToList(), ids, string.Join(" ", ids));
            }
            finally
            {
                await system.Close();
            }
        }

        /// <summary>
        /// Consumers that store their offset on the server write it to the stream log: after the listener stops, those
        /// entries are last. A restart must still find the last message.
        /// </summary>
        [TestMethod]
        public async Task Deduplication_should_find_the_last_message_after_stored_consumer_offsets()
        {
            const string name = "om_dedup_offsets";

            await Containers.GetRabbitMqAsync();

            var system = await StreamSystem.Create(CreateConfig());

            await system.CreateStream(new StreamSpec(name));

            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int PRIMARY KEY, v text);
                CREATE PUBLICATION {name}_pub FOR TABLE {name};");

            await Db.CreateSlotAsync($"{name}_slot");
            await Db.CreateSlotAsync($"{name}_replay_slot");

            PgOutput2JsonBuilder CreateBuilder(string slotName) => PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications($"{name}_pub")
                .WithPgReplicationSlot(slotName)
                .UseRabbitMqStreams(options =>
                {
                    options.StreamName = name;
                    options.StreamSystemConfig = CreateConfig();
                    options.LastPositionTimeout = System.TimeSpan.FromSeconds(10);
                    options.UseDeduplication = true;
                });

            try
            {
                await using (new RunningListener(CreateBuilder($"{name}_slot")))
                {
                    await Db.ExecuteAsync($"INSERT INTO {name} VALUES (1, 'a'), (2, 'b'); INSERT INTO {name} VALUES (3, 'c');");

                    await ReadIdsAsync(system, name, 3);
                }

                // three consumers read to the end and store their offset, one after the other
                for (var c = 0; c < 3; c++)
                {
                    var reference = $"{name}_consumer{c}";
                    var stored = new TaskCompletionSource();

                    var consumer = await Consumer.Create(new ConsumerConfig(system, name)
                    {
                        Reference = reference,
                        OffsetSpec = new OffsetTypeFirst(),
                        MessageHandler = async (_, source, context, message) =>
                        {
                            using var json = System.Text.Json.JsonDocument.Parse(message.Data.Contents);

                            if (json.RootElement.GetProperty("r").GetProperty("id").GetInt32() == 3)
                            {
                                await source.StoreOffset(context.Offset);
                                stored.TrySetResult();
                            }
                        },
                    });

                    await stored.Task.WaitAsync(System.TimeSpan.FromSeconds(30));
                    await Wait.UntilAsync(() => system.TryQueryOffset(reference, name).Result != null, $"the offset of {reference}");
                    await consumer.Close();
                }

                await Db.ExecuteAsync($"INSERT INTO {name} VALUES (4, 'd')");

                using var logs = new CollectingLoggerFactory();

                await using (new RunningListener(CreateBuilder($"{name}_replay_slot").WithLoggerFactory(logs)))
                {
                    try
                    {
                        await ReadIdsAsync(system, name, 4);
                    }
                    catch (System.TimeoutException e)
                    {
                        Assert.Fail($"{e.Message}\n{logs}");
                    }
                }

                CollectionAssert.AreEqual(new[] { 1, 2, 3, 4 }, await ReadIdsAsync(system, name, 4));
            }
            finally
            {
                await system.Close();
            }
        }

        /// <summary>
        /// The broker closes the connections in the middle of a stream of changes: the batch fails, the listener connects
        /// again and goes on after the last message in the stream. Every row is in the stream once, in order, without a gap.
        /// The rows are inserted until the end, so that a batch is being published when the connections close. A close
        /// between two batches fails nothing (the next batch makes a new producer), and the connections are closed again.
        /// </summary>
        [TestMethod]
        public async Task Deduplication_should_leave_no_gap_when_the_connection_drops()
        {
            const string name = "om_dedup_drop";

            var rabbitMq = await Containers.GetRabbitMqAsync();

            var system = await StreamSystem.Create(CreateConfig());

            await system.CreateStream(new StreamSpec(name));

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
                .WithReconnectDelay(System.TimeSpan.FromSeconds(1))
                .UseRabbitMqStreams(options =>
                {
                    options.StreamName = name;
                    options.StreamSystemConfig = CreateConfig();
                    options.UseDeduplication = true;
                })
                .WithBatchSize(500);

            var rows = 0;

            using var stopInserts = new System.Threading.CancellationTokenSource();

            try
            {
                await using (new RunningListener(builder))
                {
                    // one transaction each, until the end
                    var inserts = Task.Run(async () =>
                    {
                        while (!stopInserts.IsCancellationRequested)
                        {
                            await Db.ExecuteAsync($"INSERT INTO {name} VALUES ({rows + 1}, 'a')");

                            System.Threading.Volatile.Write(ref rows, rows + 1);
                        }
                    });

                    try
                    {
                        await ReadIdsAsync(system, name, 300);

                        for (var attempt = 1; ; attempt++)
                        {
                            // the connections of this test too
                            var closed = await rabbitMq.ExecAsync(["rabbitmqctl", "close_all_connections", "test"]);

                            Assert.AreEqual(0, closed.ExitCode, closed.Stderr);

                            try
                            {
                                // the messages in flight fail when the client gives up on their confirmations, after about 20 s
                                await Wait.UntilAsync(() => logs.Contains(Microsoft.Extensions.Logging.LogLevel.Error, "Error in replication listener"), "the failed batch", 60);
                                break;
                            }
                            catch (System.TimeoutException) when (attempt < 3)
                            {
                                // closed between two batches
                            }
                        }

                        var stream = await StreamSystem.Create(CreateConfig());

                        try
                        {
                            // rows the listener publishes after it connected again
                            await ReadIdsAsync(stream, name, System.Threading.Volatile.Read(ref rows) + 300);

                            stopInserts.Cancel();

                            await inserts;

                            // and every row, before the listener stops
                            await ReadIdsAsync(stream, name, rows);
                        }
                        finally
                        {
                            await stream.Close();
                        }
                    }
                    finally
                    {
                        stopInserts.Cancel();

                        await inserts;
                    }
                }

                var check = await StreamSystem.Create(CreateConfig());

                try
                {
                    CollectionAssert.AreEqual(Enumerable.Range(1, rows).ToList(), await ReadIdsAsync(check, name, rows));
                }
                finally
                {
                    await check.Close();
                }
            }
            finally
            {
                try { await system.Close(); } catch (System.Exception) { }
            }
        }

        [TestMethod]
        [DataRow(true, false, "super stream")]
        [DataRow(false, true, "initial data copy")]
        public void Deduplication_should_not_build_with_a_super_stream_or_the_initial_copy(bool superStream, bool copy, string expected)
        {
            var builder = PgOutput2JsonBuilder.Create()
                .WithPgConnectionString("Host=localhost")
                .WithPgPublications("p")
                .WithPgReplicationSlot("s")
                .WithInitialDataCopy(copy)
                .UseRabbitMqStreams(options =>
                {
                    options.IsSuperStream = superStream;
                    options.UseDeduplication = true;
                });

            var e = Assert.ThrowsExactly<System.InvalidOperationException>(() => builder.Build());

            StringAssert.Contains(e.Message, expected);
        }

        [TestMethod]
        public async Task Super_stream_should_keep_a_row_in_one_partition_in_order()
        {
            var partitions = await PublishToSuperStreamAsync("om_super_key", builder => builder);

            // routed by the message id, which is the key of the row
            AssertRoutedBy(partitions, m => m.Id.ToString());
        }

        [TestMethod]
        public async Task Super_stream_should_route_by_the_partition_key_columns()
        {
            var partitions = await PublishToSuperStreamAsync("om_super_pk", builder => builder.WithPartitionKeyFields("public.om_super_pk", "tenant"));

            AssertRoutedBy(partitions, m => m.Tenant.ToString());

            // seven tenants in three partitions: rows with different keys share a partition only through the tenant
            Assert.IsTrue(partitions.Any(p => p.Select(m => m.Tenant).Distinct().Count() > 1), "no partition has two tenants");
        }

        private const int SuperPartitions = 3;
        private const int SuperRows = 40;

        /// <summary>
        /// Every routing value must be in one partition only, with its changes in the order they were made.
        /// </summary>
        private static void AssertRoutedBy(List<List<(string Change, int Id, int Tenant)>> partitions, System.Func<(string Change, int Id, int Tenant), string> routingValue)
        {
            Assert.IsTrue(partitions.Count(p => p.Count > 0) > 1, "all the messages went to one partition");

            var partitionOf = new Dictionary<string, int>();

            for (var i = 0; i < partitions.Count; i++)
            {
                foreach (var message in partitions[i])
                {
                    var value = routingValue(message);

                    Assert.AreEqual(i, partitionOf.TryGetValue(value, out var known) ? known : partitionOf[value] = i, $"{value} is in two partitions");
                }

                foreach (var row in partitions[i].GroupBy(m => m.Id))
                {
                    Assert.AreEqual("I U", string.Join(" ", row.Select(m => m.Change)), $"row {row.Key}");
                }

                // the inserts are one statement and the updates another, both in the order of the ids
                foreach (var change in partitions[i].GroupBy(m => m.Change))
                {
                    var ids = change.Select(m => m.Id).ToList();

                    CollectionAssert.AreEqual(ids.OrderBy(id => id).ToList(), ids, $"{change.Key} in partition {i}");
                }
            }
        }

        /// <summary>
        /// Inserts and updates rows with a super stream as the output, and returns the messages of each partition.
        /// </summary>
        private static async Task<List<List<(string Change, int Id, int Tenant)>>> PublishToSuperStreamAsync(string name, System.Func<PgOutput2JsonBuilder, PgOutput2JsonBuilder> configure)
        {
            await Containers.GetRabbitMqAsync();

            var system = await StreamSystem.Create(CreateConfig());

            await system.CreateSuperStream(new PartitionsSuperStreamSpec(name, SuperPartitions));

            var received = Enumerable.Range(0, SuperPartitions).Select(_ => new ConcurrentQueue<string>()).ToList();
            var consumers = new List<Consumer>();

            try
            {
                // one consumer per partition stream, to see what each partition has
                for (var i = 0; i < SuperPartitions; i++)
                {
                    var queue = received[i];

                    consumers.Add(await Consumer.Create(new ConsumerConfig(system, $"{name}-{i}")
                    {
                        OffsetSpec = new OffsetTypeFirst(),
                        MessageHandler = (_, _, _, message) =>
                        {
                            queue.Enqueue(Encoding.UTF8.GetString(message.Data.Contents));

                            return Task.CompletedTask;
                        },
                    }));
                }

                await Db.ExecuteAsync($@"
                    CREATE TABLE {name} (id int PRIMARY KEY, tenant int, v text);
                    CREATE PUBLICATION {name}_pub FOR TABLE {name};");

                await Db.CreateSlotAsync($"{name}_slot");

                var builder = configure(PgOutput2JsonBuilder.Create()
                    .WithPgConnectionString(Containers.PgConnectionString)
                    .WithPgPublications($"{name}_pub")
                    .WithPgReplicationSlot($"{name}_slot")
                    .UseRabbitMqStreams(options =>
                    {
                        options.StreamName = name;
                        options.IsSuperStream = true;
                        options.StreamSystemConfig = CreateConfig();
                    }));

                await using (new RunningListener(builder))
                {
                    await Db.ExecuteAsync($"INSERT INTO {name} SELECT i, i % 7, 'a' FROM generate_series(1, {SuperRows}) i");
                    await Db.ExecuteAsync($"UPDATE {name} SET v = 'b'");

                    await Wait.UntilAsync(() => received.Sum(q => q.Count) >= SuperRows * 2, $"{SuperRows * 2} messages in the super stream", 60);
                }

                Assert.AreEqual(SuperRows * 2, received.Sum(q => q.Count));

                return received.Select(queue => queue.Select(body =>
                {
                    using var json = System.Text.Json.JsonDocument.Parse(body);

                    var row = json.RootElement.GetProperty("r");

                    return (json.RootElement.GetProperty("c").GetString()!, row.GetProperty("id").GetInt32(), row.GetProperty("tenant").GetInt32());
                }).ToList()).ToList();
            }
            finally
            {
                foreach (var consumer in consumers) await consumer.Close();

                await system.Close();
            }
        }
    }
}
