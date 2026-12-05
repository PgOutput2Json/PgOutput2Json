using System;
using System.Collections.Generic;
using System.Threading.Tasks;

using Microsoft.Extensions.Logging;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace PgOutput2Json.IntegrationTests.Outputs
{
    /// <summary>
    /// The same changes for every output that keeps a copy of the tables (SQLite, MongoDB, DynamoDB):
    /// an initial copy, then inserts, updates, deletes, key changes (one of a row with an unchanged large value),
    /// nulls, arrays and binary data. The second table has its key in the last column, the third a key of two columns.
    /// </summary>
    internal static class StoreScenario
    {
        /// <summary>
        /// Runs the scenario. <paramref name="readAsync"/> returns the rows of a table in the store, in a form
        /// the test compares with what it expects; it is polled until it returns <paramref name="expected"/>.
        /// </summary>
        public static async Task RunAsync(string name,
                                          Func<PgOutput2JsonBuilder, PgOutput2JsonBuilder> useStore,
                                          Func<string, Task<string>> readAsync,
                                          string expectedAfterCopy,
                                          string expected,
                                          string expectedKeyLast,
                                          string expectedCompositeKey)
        {
            // the expected rows are multi-line literals in the tests, and a Windows checkout gives them CRLF line ends
            expectedAfterCopy = expectedAfterCopy.ReplaceLineEndings("\n");
            expected = expected.ReplaceLineEndings("\n");
            expectedKeyLast = expectedKeyLast.ReplaceLineEndings("\n");
            expectedCompositeKey = expectedCompositeKey.ReplaceLineEndings("\n");

            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int PRIMARY KEY, v text, n numeric(10,2), b bool, tags text[], d bytea, big text);
                ALTER TABLE {name} ALTER COLUMN big SET STORAGE EXTERNAL;
                CREATE TABLE {name}_kl (v text, id int PRIMARY KEY);
                CREATE TABLE {name}_ck (id int, v text, code text, PRIMARY KEY (id, code));
                INSERT INTO {name} VALUES (1, 'one', 1.50, true, ARRAY['a', 'b c'], '\x0102', repeat('x', 3000)), (2, 'two', NULL, false, NULL, NULL, NULL);
                INSERT INTO {name}_kl VALUES ('copied', 1);
                INSERT INTO {name}_ck VALUES (1, 'copied', 'x'), (2, 'copied', 'y');
                CREATE PUBLICATION {name}_pub FOR TABLE {name}, {name}_kl, {name}_ck;");

            await Db.CreateSlotAsync($"{name}_slot");

            using var logs = new CollectingLoggerFactory();

            PgOutput2JsonBuilder CreateBuilder() => useStore(PgOutput2JsonBuilder.Create()
                .WithLoggerFactory(logs)
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications($"{name}_pub")
                .WithPgReplicationSlot($"{name}_slot")
                .WithInitialDataCopy(true))
                // a store reads compact rows, wherever and however the write mode is set
                .WithJsonOptions(options => options.WriteMode = JsonWriteMode.Default);

            async Task WaitForAsync(string table, string expectedRows, string what)
            {
                var actual = "";

                try
                {
                    await Wait.UntilAsync(async () => (actual = await readAsync(table)) == expectedRows, what);
                }
                catch (TimeoutException)
                {
                    Assert.AreEqual(expectedRows, actual, $"{what}. Logged: {logs}");
                }
            }

            await using (new RunningListener(CreateBuilder()))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync($"{name}_slot") == $"public.{name}:ready,public.{name}_ck:ready,public.{name}_kl:ready", "the tables ready");

                await WaitForAsync(name, expectedAfterCopy, "the copied rows");

                await Db.ExecuteAsync($@"
                    INSERT INTO {name} VALUES (3, 'three', 3, NULL, '{{}}', '\xff', NULL);
                    UPDATE {name} SET v = 'uno' WHERE id = 1;                      -- big is not sent
                    UPDATE {name} SET id = 10 WHERE id = 1;                        -- key change, big is not sent
                    UPDATE {name} SET v = NULL, n = 2.25, tags = ARRAY['x'] WHERE id = 2;
                    UPDATE {name} SET id = 30 WHERE id = 3;                        -- key change
                    INSERT INTO {name} VALUES (4, 'four', 4, true, NULL, NULL, NULL);
                    DELETE FROM {name} WHERE id = 4;

                    INSERT INTO {name}_kl VALUES ('new', 2), ('gone', 3);
                    UPDATE {name}_kl SET v = 'changed' WHERE id = 1;
                    DELETE FROM {name}_kl WHERE id = 3;

                    INSERT INTO {name}_ck VALUES (3, 'new', 'z');
                    UPDATE {name}_ck SET v = 'changed' WHERE id = 1;
                    UPDATE {name}_ck SET code = 'zz' WHERE id = 3;
                    DELETE FROM {name}_ck WHERE id = 2;");

                await WaitForAsync(name, expected, "the changes");
                await WaitForAsync($"{name}_kl", expectedKeyLast, "the changes of the table with the key last");
                await WaitForAsync($"{name}_ck", expectedCompositeKey, "the changes of the table with the key of two columns");
            }

            // a restart replays at most the unconfirmed tail, and the store ends in the same rows
            await using (new RunningListener(CreateBuilder()))
            {
                await Db.ExecuteAsync($"UPDATE {name}_kl SET v = 'after restart' WHERE id = 2");

                await WaitForAsync($"{name}_kl", expectedKeyLast.Replace("new", "after restart"), "the change after the restart");
                await WaitForAsync(name, expected, "the rows after the restart");
            }

            Assert.IsFalse(logs.Contains(LogLevel.Error, ""), $"errors were logged: {logs}");
        }

        /// <summary>
        /// Key changes replayed onto a store that already has newer rows, as when a table sync streams again what it
        /// published before a restart, or streams from before the snapshot of its copy. The rows of the table
        /// (id, v, big) go straight to a publisher of the store: copied rows, then updates that move a row to a key
        /// the copy already wrote, with the old key there or not, with all the values or with big unchanged (TOAST).
        /// <paramref name="expected"/> are the rows 6, 8, 11, 13 and 16, all with v = 'moved'.
        /// </summary>
        public static async Task RunReplayedKeyChangesAsync(string name,
                                                            Func<PgOutput2JsonBuilder, PgOutput2JsonBuilder> useStore,
                                                            Func<string, Task<string>> readAsync,
                                                            string expected)
        {
            expected = expected.ReplaceLineEndings("\n");

            var factory = useStore(PgOutput2JsonBuilder.Create()).MessagePublisherFactory!;

            var schema = $"\"s\":[\"public.{name}\",[\"id\",1,23],[\"v\",0,25],[\"big\",0,25]],";

            var changes = new List<string>
            {
                // the old key and the new one are there: the old row moves, and replaces the new one
                """{"c":"C","r":[5,"old","big of 5"]}""",
                """{"c":"C","r":[6,"copy","big of 6"]}""",
                """{"c":"U","k":[5],"r":[6,"moved","big of 6, changed"]}""",

                // only the new key is there
                """{"c":"C","r":[8,"copy","big of 8"]}""",
                """{"c":"U","k":[7],"r":[8,"moved","big of 8"]}""",

                // the same with big unchanged: it is the old row's, if that is there, else the new row keeps its own
                """{"c":"C","r":[10,"old","big of 10"]}""",
                """{"c":"C","r":[11,"copy","big of 11"]}""",
                """{"c":"U","k":[10],"r":[11,"moved","__TOAST__"]}""",

                """{"c":"C","r":[13,"copy","big of 13"]}""",
                """{"c":"U","k":[12],"r":[13,"moved","__TOAST__"]}""",

                // not a replay: the row moves to a key that is free, and keeps big
                """{"c":"C","r":[15,"old","big of 15"]}""",
                """{"c":"U","k":[15],"r":[16,"moved","__TOAST__"]}""",
            };

            await using (var publisher = factory.CreateMessagePublisher(new ReplicationListenerOptions(), $"{name}_slot", null))
            {
                ulong position = 100;

                for (var i = 0; i < changes.Count; i++)
                {
                    var isCopy = changes[i].StartsWith("{\"c\":\"C\"", StringComparison.Ordinal);

                    // a copied row has no position, a streamed change has the position of its transaction
                    var (w, n) = isCopy ? (0UL, 0UL) : (++position, 1UL);

                    var message = new JsonMessage { TxFinalLsn = w, MessageNo = n, IsTableSync = true };

                    message.TableName = $"public.{name}";
                    message.SchemaName = "public";
                    message.RelationName = name;

                    // {"c":"X", then the position, the schema with the first row, and the rest
                    message.Json.Append(changes[i], 0, 9)
                        .Append($"\"w\":{w},\"n\":{n},")
                        .Append(i == 0 ? schema : "")
                        .Append(changes[i], 9, changes[i].Length - 9);

                    await publisher.PublishAsync(message, default);
                }

                await publisher.ConfirmAsync(default);
            }

            Assert.AreEqual(expected, await readAsync(name));
        }
    }
}
