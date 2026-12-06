using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using Microsoft.VisualStudio.TestTools.UnitTesting;
using Npgsql;

namespace PgOutput2Json.IntegrationTests
{
    /// <summary>
    /// Changes that came to the source by replication: transactions with a replication origin, as a subscription
    /// applies them. A session with a replication origin set up writes the same way.
    /// </summary>
    [TestClass]
    public class ReplicatedChangesTest
    {
        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Replicated_changes_should_be_skipped_only_with_the_option(bool skip)
        {
            var name = skip ? "rc_skip" : "rc_keep";

            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int PRIMARY KEY);
                CREATE TABLE {name}_synced (id int PRIMARY KEY);
                INSERT INTO {name}_synced VALUES (0);
                CREATE PUBLICATION {name}_pub FOR TABLE {name}, {name}_synced;
                SELECT pg_replication_origin_create('{name}_origin');");

            await Db.CreateSlotAsync($"{name}_slot");

            using var copying = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();

            // the copy of the second table waits, so that its changes come from its sync worker
            var publisher = new CollectingPublisherFactory
            {
                OnPublish = message =>
                {
                    if (message.IsTableSync && message.TableName == $"public.{name}_synced" && message.Json.ToString().StartsWith("{\"c\":\"C\""))
                    {
                        copying.Set();
                        release.Wait(TimeSpan.FromSeconds(30));
                    }
                },
            };

            await using (new RunningListener(PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications($"{name}_pub")
                .WithPgReplicationSlot($"{name}_slot")
                .WithInitialDataCopy(true)
                .WithSkipReplicatedChanges(skip)
                .WithMessagePublisherFactory(publisher)))
            {
                await Wait.UntilAsync(async () => (await Db.TableStatesAsync($"{name}_slot")).StartsWith($"public.{name}:ready,"), "the first table");
                await Wait.UntilAsync(() => copying.IsSet, "the copy of the second table");

                // the origin of the session is written into the commit record of each of its transactions
                await using (var connection = new NpgsqlConnection(Containers.PgConnectionString))
                {
                    await connection.OpenAsync();

                    async Task ExecuteAsync(string sql)
                    {
                        await using var command = new NpgsqlCommand(sql, connection);
                        await command.ExecuteNonQueryAsync();
                    }

                    await ExecuteAsync($"SELECT pg_replication_origin_session_setup('{name}_origin')");
                    await ExecuteAsync($"BEGIN; INSERT INTO {name} VALUES (1); INSERT INTO {name}_synced VALUES (1); SELECT pg_logical_emit_message(true, 'app', 'replicated'); COMMIT;");
                    await ExecuteAsync("SELECT pg_replication_origin_session_reset()");
                }

                await Db.ExecuteAsync($"INSERT INTO {name}_synced VALUES (2)");
                await Db.ExecuteAsync($"INSERT INTO {name} VALUES (2)");

                // the main stream hands the second table over where it is when the worker asks: past these writes,
                // so that the worker publishes the second table's changes
                await Wait.UntilAsync(() => publisher.Messages.Any(m => m.Table == $"public.{name}" && m.Json.Contains("\"id\":2")), "the main stream");

                release.Set();

                await Wait.UntilAsync(async () => await Db.TableStatesAsync($"{name}_slot") == $"public.{name}:ready,public.{name}_synced:ready", "the sync");
                await Wait.UntilAsync(() => publisher.Messages.Count(m => m.Json.Contains("\"id\":2")) == 2, "the local inserts");
            }

            var changes = publisher.Messages.Where(m => !m.Json.StartsWith("{\"c\":\"C\"")).ToList();
            var all = string.Join(Environment.NewLine, changes.Select(m => $"{m.Json} sync={m.IsTableSync}"));

            var replicated = changes.Where(m => m.Json.Contains("\"id\":1") || m.Json.Contains("\"d\":\"replicated\"")).ToList();

            Assert.AreEqual(skip ? 0 : 3, replicated.Count, all);

            // the first table's changes come from the main stream, the second one's from its sync worker, which skips them too
            Assert.IsFalse(changes.Single(m => m.Table == $"public.{name}" && m.Json.Contains("\"id\":2")).IsTableSync, all);
            Assert.IsTrue(changes.Single(m => m.Table == $"public.{name}_synced" && m.Json.Contains("\"id\":2")).IsTableSync, all);

            if (!skip)
            {
                Assert.IsTrue(changes.Single(m => m.Table == $"public.{name}_synced" && m.Json.Contains("\"id\":1")).IsTableSync, all);
            }
        }
    }
}
