using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using Microsoft.Extensions.Logging;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Npgsql;
using Testcontainers.PostgreSql;

namespace PgOutput2Json.IntegrationTests
{
    /// <summary>
    /// The epoch ("e") and timeline ("tl") of the deduplication key.
    /// </summary>
    [TestClass]
    public class SourceLineageTest
    {
        [TestMethod]
        public async Task Every_message_should_carry_the_epoch_and_the_timeline()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE sl_keys (id int PRIMARY KEY);
                INSERT INTO sl_keys VALUES (1);
                CREATE PUBLICATION sl_keys_pub FOR TABLE sl_keys;");

            await Db.CreateSlotAsync("sl_keys_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications("sl_keys_pub")
                .WithPgReplicationSlot("sl_keys_slot")
                .WithInitialDataCopy(true)
                .WithMessagePublisherFactory(publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("sl_keys_slot") == "public.sl_keys:ready", "the sync");

                await Db.ExecuteAsync("INSERT INTO sl_keys VALUES (2)");
                await Db.ExecuteAsync("SELECT pg_logical_emit_message(true, 'app', 'in-transaction')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 3, "3 messages");
            }

            var messages = publisher.Messages;

            // the copied row: the key of the sync slot's position, below the changes after the copy
            Assert.AreEqual("C", Change(messages[0]));
            Assert.IsTrue(messages[0].TxFinalLsn > 0);
            StringAssert.Contains(messages[0].Json, $"\"w\":{messages[0].TxFinalLsn},\"n\":0,\"e\":0,\"tl\":1");
            Assert.AreEqual((0U, 1U, 0UL), (messages[0].Epoch, messages[0].Timeline, messages[0].MessageNo));
            Assert.IsTrue(messages[1].TxFinalLsn > messages[0].TxFinalLsn);

            // the test server never was a standby: timeline 1, and the first system identifier of the slot: epoch 0
            foreach (var message in messages.Skip(1))
            {
                StringAssert.Contains(message.Json, $"\"w\":{message.TxFinalLsn},\"n\":{message.MessageNo},\"e\":0,\"tl\":1");
                Assert.AreEqual((0U, 1U), (message.Epoch, message.Timeline));
            }

            Assert.AreEqual("I", Change(messages[1]));
            Assert.AreEqual("M", Change(messages[2]));
        }

        /// <summary>
        /// The state tables carried over to another cluster (the green cluster of a blue/green switch): another system
        /// identifier, so the epoch goes up. The table states stay, so nothing is copied again.
        /// </summary>
        [TestMethod]
        public async Task Another_system_identifier_should_start_a_new_epoch()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE sl_epoch (id int PRIMARY KEY);
                INSERT INTO sl_epoch VALUES (1);
                CREATE PUBLICATION sl_epoch_pub FOR TABLE sl_epoch;");

            await Db.CreateSlotAsync("sl_epoch_slot");

            var publisher = new CollectingPublisherFactory();
            var logger = new CollectingLoggerFactory();

            PgOutput2JsonBuilder CreateBuilder() => PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications("sl_epoch_pub")
                .WithPgReplicationSlot("sl_epoch_slot")
                .WithInitialDataCopy(true)
                .WithLoggerFactory(logger)
                .WithMessagePublisherFactory(publisher);

            await using (new RunningListener(CreateBuilder()))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("sl_epoch_slot") == "public.sl_epoch:ready", "the sync");
            }

            var systemId = await Db.ScalarAsync<string>("SELECT system_identifier::text FROM pg_control_system()");

            Assert.AreEqual($"{systemId}:0", await Db.ScalarAsync<string>(
                "SELECT system_identifier || ':' || epoch FROM pgoutput2json.source_epoch WHERE slot_name = 'sl_epoch_slot'"));

            // as if the rows came from another cluster
            await Db.ExecuteAsync("UPDATE pgoutput2json.source_epoch SET system_identifier = '42' WHERE slot_name = 'sl_epoch_slot'");
            await Db.ExecuteAsync("INSERT INTO sl_epoch VALUES (2)");

            await using (new RunningListener(CreateBuilder()))
            {
                await Wait.UntilAsync(() => publisher.Messages.Count >= 2, "the insert");
            }

            var messages = publisher.Messages;

            Assert.AreEqual(2, messages.Count, "the table must not be copied again");
            Assert.AreEqual((0U, 1U), (messages[0].Epoch, messages[0].Timeline));
            Assert.AreEqual("I", Change(messages[1]));
            Assert.AreEqual((1U, 1U), (messages[1].Epoch, messages[1].Timeline));
            StringAssert.Contains(messages[1].Json, "\"e\":1,\"tl\":1");

            Assert.AreEqual($"{systemId}:1", await Db.ScalarAsync<string>(
                "SELECT system_identifier || ':' || epoch FROM pgoutput2json.source_epoch WHERE slot_name = 'sl_epoch_slot'"));

            Assert.IsTrue(logger.Contains(LogLevel.Warning, "The source is another cluster"), logger.ToString());
        }

        /// <summary>
        /// A position from a later epoch than the source's: the source lost its epoch (its state tables were not
        /// carried over), and every change would be skipped. The listener stops instead.
        /// </summary>
        [TestMethod]
        public async Task A_position_from_a_later_epoch_should_stop_the_listener()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE sl_ahead (id int PRIMARY KEY);
                CREATE PUBLICATION sl_ahead_pub FOR TABLE sl_ahead;");

            await Db.CreateSlotAsync("sl_ahead_slot");

            var publisher = new PositionPublisherFactory((5, 1, 0, 0));
            var logger = new CollectingLoggerFactory();

            await using (new RunningListener(PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications("sl_ahead_pub")
                .WithPgReplicationSlot("sl_ahead_slot")
                .WithLoggerFactory(logger)
                .WithMessagePublisherFactory(publisher)))
            {
                await Wait.UntilAsync(() => logger.Contains(LogLevel.Error, "is from epoch 5, but the source is at epoch 0"), "the error");

                await Db.ExecuteAsync("INSERT INTO sl_ahead VALUES (1)");
                await Task.Delay(500);
            }

            Assert.AreEqual(0, publisher.Published, "nothing may be published");
        }

        /// <summary>
        /// A promoted standby starts timeline 2. A change before the switch point, decoded after the promotion,
        /// keeps timeline 1, so its key is the one it had before; a change after it gets timeline 2.
        /// A server of its own, since it is restarted as a standby and promoted.
        /// </summary>
        [TestMethod]
        public async Task A_promoted_server_should_label_each_change_with_its_own_timeline()
        {
            var container = new PostgreSqlBuilder(Containers.PgImage)
                .WithCommand("-c", "wal_level=logical")
                .Build();

            await using var containerScope = container.ConfigureAwait(false);

            await container.StartAsync();

            async Task ExecuteAsync(string sql)
            {
                await using var connection = new NpgsqlConnection(container.GetConnectionString());
                await connection.OpenAsync();
                await using var command = new NpgsqlCommand(sql, connection);
                await command.ExecuteNonQueryAsync();
            }

            await ExecuteAsync(@"
                CREATE TABLE tl_table (id int PRIMARY KEY);
                CREATE PUBLICATION tl_pub FOR TABLE tl_table;");

            await ExecuteAsync("SELECT pg_create_logical_replication_slot('tl_slot', 'pgoutput')");

            var publisher = new CollectingPublisherFactory();
            var logger = new CollectingLoggerFactory();

            PgOutput2JsonBuilder CreateBuilder() => PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(container.GetConnectionString())
                .WithPgPublications("tl_pub")
                .WithPgReplicationSlot("tl_slot")
                .WithLoggerFactory(logger)
                .WithMessagePublisherFactory(publisher);

            await using (new RunningListener(CreateBuilder()))
            {
                await ExecuteAsync("INSERT INTO tl_table VALUES (1)");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 1, "the first insert");
                await Wait.UntilAsync(() => publisher.LastConfirmed.TxFinalLsn == publisher.Messages[0].TxFinalLsn, "the confirm");
            }

            // before the switch, and not confirmed: decoded again after the promotion
            await ExecuteAsync("INSERT INTO tl_table VALUES (2)");

            // restarted as a standby with no primary, then promoted: timeline 2
            var signal = await container.ExecAsync(["sh", "-c", "touch \"$PGDATA/standby.signal\" && chown postgres \"$PGDATA/standby.signal\""]);
            Assert.AreEqual(0, signal.ExitCode, signal.Stderr);

            await container.StopAsync();
            await container.StartAsync();

            await Wait.UntilAsync(async () =>
            {
                try
                {
                    await ExecuteAsync("SELECT 1");
                    return true;
                }
                catch (NpgsqlException)
                {
                    return false;
                }
            }, "the standby");

            await ExecuteAsync("SELECT pg_promote()");
            await ExecuteAsync("INSERT INTO tl_table VALUES (3)");

            await using (new RunningListener(CreateBuilder()))
            {
                try
                {
                    await Wait.UntilAsync(() => publisher.Messages.Count >= 3, "the inserts before and after the promotion");
                }
                catch (TimeoutException)
                {
                    Assert.Fail($"{publisher.Messages.Count} messages{Environment.NewLine}{logger}");
                }
            }

            var messages = publisher.Messages;

            Assert.AreEqual(3, messages.Count, string.Join(Environment.NewLine, messages.Select(m => m.Json)));
            StringAssert.Contains(messages[0].Json, "\"id\":1");
            StringAssert.Contains(messages[1].Json, "\"id\":2");
            StringAssert.Contains(messages[2].Json, "\"id\":3");

            Assert.AreEqual(1U, messages[0].Timeline);
            Assert.AreEqual(1U, messages[1].Timeline, "the change before the switch point keeps its timeline");
            Assert.AreEqual(2U, messages[2].Timeline);
            Assert.IsTrue(messages.All(m => m.Epoch == 0), "a promoted standby is the same cluster");
        }

        private static string Change(PublishedMessage message) => message.Json.Substring(6, 1);

        /// <summary>
        /// Returns a fixed position, and counts what it is given.
        /// </summary>
        private sealed class PositionPublisherFactory((uint, uint, ulong, ulong) position) : IMessagePublisherFactory
        {
            private int _published;

            public (uint, uint, ulong, ulong) Position { get; } = position;

            public int Published => Volatile.Read(ref _published);

            public IMessagePublisher CreateMessagePublisher(ReplicationListenerOptions listenerOptions, string slotName, ILoggerFactory? loggerFactory)
            {
                return new Publisher(this);
            }

            private sealed class Publisher(PositionPublisherFactory owner) : MessagePublisher
            {
                public override Task PublishAsync(JsonMessage jsonMessage, CancellationToken token)
                {
                    Interlocked.Increment(ref owner._published);
                    return Task.CompletedTask;
                }

                public override Task ConfirmAsync(CancellationToken token) => Task.CompletedTask;

                public override Task<(uint Epoch, uint Timeline, ulong TxFinalLsn, ulong MessageNo)> GetLastPublishedPositionAsync(CancellationToken token)
                {
                    return Task.FromResult(owner.Position);
                }

                public override ValueTask DisposeAsync() => ValueTask.CompletedTask;
            }
        }
    }
}
