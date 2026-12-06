using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

using Microsoft.Extensions.Logging;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Npgsql;

namespace PgOutput2Json.IntegrationTests
{
    [TestClass]
    public class TableSyncTest
    {
        private static PgOutput2JsonBuilder CreateBuilder(string name, CollectingPublisherFactory publisher, bool copyData = true)
        {
            return PgOutput2JsonBuilder.Create()
                .WithPgConnectionString(Containers.PgConnectionString)
                .WithPgPublications($"{name}_pub")
                .WithPgReplicationSlot($"{name}_slot")
                .WithInitialDataCopy(copyData)
                .WithJsonOptions(options => options.WriteTableNames = true)
                .WithMessagePublisherFactory(publisher);
        }

        private static string Describe(IEnumerable<PublishedMessage> messages)
        {
            return string.Join(" ", messages.Select(m => $"{ChangeType(m)}{m.Key}"));
        }

        private static string ChangeType(PublishedMessage message)
        {
            using var json = JsonDocument.Parse(message.Json);

            return json.RootElement.GetProperty("c").GetString()!;
        }

        /// <summary>
        /// Applies the messages of a table, in the order they were published, the way a consumer would.
        /// </summary>
        private static Dictionary<int, string> Apply(IEnumerable<PublishedMessage> messages, string table)
        {
            var rows = new Dictionary<int, string>();

            foreach (var message in messages.Where(m => m.Table == table))
            {
                using var json = JsonDocument.Parse(message.Json);

                var root = json.RootElement;

                // a delete, or an update that changed the key, has the old key
                if (root.TryGetProperty("k", out var key))
                {
                    rows.Remove(key.GetProperty("id").GetInt32());
                }

                if (root.GetProperty("c").GetString() != "D")
                {
                    rows[root.GetProperty("r").GetProperty("id").GetInt32()] = root.GetProperty("r").GetProperty("v").GetString()!;
                }
            }

            return rows;
        }

        /// <summary>
        /// Applies the messages of a table the way ClickHouse does: per row, the one with the highest key (e, tl, w, n)
        /// is kept, whatever the order they were published in; of equal keys the last one.
        /// </summary>
        private static Dictionary<int, string> ApplyByKey(IEnumerable<PublishedMessage> messages, string table)
        {
            var rows = new Dictionary<int, ((uint, uint, ulong, ulong) Key, string? Value)>();

            void Set(int id, (uint, uint, ulong, ulong) key, string? value)
            {
                if (!rows.TryGetValue(id, out var row) || key.CompareTo(row.Key) >= 0) rows[id] = (key, value);
            }

            foreach (var message in messages.Where(m => m.Table == table))
            {
                using var json = JsonDocument.Parse(message.Json);

                var root = json.RootElement;
                var key = (message.Epoch, message.Timeline, message.TxFinalLsn, message.MessageNo);

                // a delete, or an update that changed the key, deletes the old key
                if (root.TryGetProperty("k", out var oldKey))
                {
                    Set(oldKey.GetProperty("id").GetInt32(), key, null);
                }

                if (root.GetProperty("c").GetString() != "D")
                {
                    Set(root.GetProperty("r").GetProperty("id").GetInt32(), key, root.GetProperty("r").GetProperty("v").GetString()!);
                }
            }

            return rows.Where(x => x.Value.Value != null).ToDictionary(x => x.Key, x => x.Value.Value!);
        }

        private static async Task<Dictionary<int, string>> ReadTableAsync(string table)
        {
            var rows = new Dictionary<int, string>();

            await using var connection = new NpgsqlConnection(Containers.PgConnectionString);
            await connection.OpenAsync();

            await using var command = new NpgsqlCommand($"SELECT id, v FROM {table}", connection);
            await using var reader = await command.ExecuteReaderAsync();

            while (await reader.ReadAsync())
            {
                rows[reader.GetInt32(0)] = reader.GetString(1);
            }

            return rows;
        }

        private static void AssertSameRows(Dictionary<int, string> expected, Dictionary<int, string> actual, string table)
        {
            var differences = expected.Keys.Union(actual.Keys)
                .Where(id => !expected.TryGetValue(id, out var e) || !actual.TryGetValue(id, out var a) || e != a)
                .OrderBy(id => id)
                .Take(10)
                .Select(id => $"{id}: table={(expected.TryGetValue(id, out var e) ? e : "-")} output={(actual.TryGetValue(id, out var a) ? a : "-")}")
                .ToList();

            Assert.AreEqual(0, differences.Count, $"{table} differs: {string.Join(", ", differences)}");
        }

        /// <summary>
        /// Inserts, updates and deletes rows of the tables, each statement its own transaction, until cancelled.
        /// </summary>
        private static async Task WriteAsync(string[] tables, int firstNewId, CancellationToken token)
        {
            var random = new Random(1);
            var nextId = firstNewId;

            await using var connection = new NpgsqlConnection(Containers.PgConnectionString);
            await connection.OpenAsync();

            for (var i = 0; !token.IsCancellationRequested; i++)
            {
                var table = tables[i % tables.Length];
                var id = random.Next(1, nextId);

                var sql = random.Next(4) switch
                {
                    0 => $"INSERT INTO {table} VALUES ({nextId++}, 'new')",
                    1 => $"DELETE FROM {table} WHERE id = {id}",
                    _ => $"UPDATE {table} SET v = 'u{i}' WHERE id = {id}",
                };

                await using var command = new NpgsqlCommand(sql, connection);
                await command.ExecuteNonQueryAsync();
            }
        }

        [TestMethod]
        public async Task Writes_during_the_sync_should_end_in_the_same_rows_at_the_output()
        {
            var tables = new[] { "ts_wr_a", "ts_wr_b", "ts_wr_c", "ts_wr_d" };

            // d is not copied (registered while the copy is off), so the main stream has work throughout
            await Db.ExecuteAsync(string.Concat(tables.Select(t => $@"
                CREATE TABLE {t} (id int PRIMARY KEY, v text);
                INSERT INTO {t} SELECT i, 'copy' FROM generate_series(1, 5000) i;")) + @"
                CREATE PUBLICATION ts_wr_pub FOR TABLE ts_wr_d;");

            await Db.CreateSlotAsync("ts_wr_slot");

            using var logs = new CollectingLoggerFactory();

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_wr", publisher, copyData: false)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_wr_slot") == "public.ts_wr_d:ready", "the table state");
            }

            await Db.ExecuteAsync("ALTER PUBLICATION ts_wr_pub ADD TABLE ts_wr_a, ts_wr_b, ts_wr_c");

            publisher.SyncConfirmDelay = TimeSpan.FromMilliseconds(20);

            using var stopWriting = new CancellationTokenSource();

            var writer = Task.Run(() => WriteAsync(tables, 5001, stopWriting.Token));

            await using (new RunningListener(CreateBuilder("ts_wr", publisher).WithLoggerFactory(logs)))
            {
                await Wait.UntilAsync(
                    async () => await Db.TableStatesAsync("ts_wr_slot") == "public.ts_wr_a:ready,public.ts_wr_b:ready,public.ts_wr_c:ready,public.ts_wr_d:ready",
                    "all tables ready", 120);

                await Wait.UntilAsync(async () => await CountSyncSlotsAsync("ts_wr") == 0, "the sync slots dropped");

                // keep writing for a while after the handover
                await Task.Delay(500);

                stopWriting.Cancel();
                await writer;

                await Db.ExecuteAsync("INSERT INTO ts_wr_d VALUES (0, 'last')");

                await Wait.UntilAsync(() => publisher.Messages.Any(m => m.Table == "public.ts_wr_d" && m.Key == "[0]"), "the last row");
            }

            var messages = publisher.Messages;

            foreach (var table in tables.Take(3))
            {
                AssertSameRows(await ReadTableAsync(table), Apply(messages, $"public.{table}"), table);
            }

            // nothing was restarted, so no change may be published twice
            var changes = messages.Where(m => ChangeType(m) != "C").ToList();

            Assert.AreEqual(changes.Count, changes.Select(m => (m.TxFinalLsn, m.MessageNo)).Distinct().Count(), "a change was published twice");

            // the test is only worth something if the workers had to catch up and the main stream took over
            foreach (var table in tables.Take(3))
            {
                Assert.IsTrue(messages.Count(m => m.Table == $"public.{table}" && ChangeType(m) == "C") > 4000, $"{table} was not copied");
                Assert.IsTrue(changes.Any(m => m.Table == $"public.{table}" && m.IsTableSync), $"no change of {table} came from the sync worker");
                Assert.IsTrue(changes.Any(m => m.Table == $"public.{table}" && !m.IsTableSync), $"no change of {table} came from the main stream");
            }

            Assert.IsFalse(messages.Any(m => m.Table == "public.ts_wr_d" && m.IsTableSync), "the ready table was synced");

            Assert.IsFalse(logs.Contains(LogLevel.Error, ""), $"errors were logged: {logs}");
            Assert.IsFalse(logs.Contains(LogLevel.Warning, "Could not"), $"warnings were logged: {logs}");
        }

        [TestMethod]
        public async Task Table_published_while_running_should_be_synced_without_a_restart()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE ts_new_a (id int PRIMARY KEY, v text);
                CREATE TABLE ts_new_b (id int PRIMARY KEY, v text);
                INSERT INTO ts_new_a VALUES (1, 'a');
                INSERT INTO ts_new_b VALUES (10, 'b'), (11, 'b');
                CREATE PUBLICATION ts_new_pub FOR TABLE ts_new_a;");

            await Db.CreateSlotAsync("ts_new_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_new", publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_new_slot") == "public.ts_new_a:ready", "the first table ready");

                await Db.ExecuteAsync("ALTER PUBLICATION ts_new_pub ADD TABLE ts_new_b");

                // the listener learns about the table from its first change
                await Db.ExecuteAsync("INSERT INTO ts_new_b VALUES (12, 'b')");

                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_new_slot") == "public.ts_new_a:ready,public.ts_new_b:ready", "the new table ready");

                await Db.ExecuteAsync("UPDATE ts_new_b SET v = 'c' WHERE id = 10");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 5, "the update");
            }

            Assert.AreEqual("C[1] C[10] C[11] C[12] U[10]", Describe(publisher.Messages));
        }

        [TestMethod]
        public async Task Copied_text_that_is_backslash_N_should_not_be_null()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE ts_bn (id int PRIMARY KEY, v text);
                INSERT INTO ts_bn VALUES (1, '\N'), (2, NULL);
                CREATE PUBLICATION ts_bn_pub FOR TABLE ts_bn;");

            await Db.CreateSlotAsync("ts_bn_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_bn", publisher).WithJsonOptions(o => o.WriteNulls = true)))
            {
                await Wait.UntilAsync(() => publisher.Messages.Count >= 2, "the copied rows");
            }

            CollectionAssert.AreEqual(
                new[] { """{"id":1,"v":"\\N"}""", """{"id":2,"v":null}""" },
                publisher.Messages.Select(m => JsonDocument.Parse(m.Json).RootElement.GetProperty("r").GetRawText()).ToArray());
        }

        [TestMethod]
        public async Task Copied_rows_should_have_the_key_of_the_replica_identity_like_the_streamed_ones()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE ts_ri_full (id int PRIMARY KEY, v text);
                ALTER TABLE ts_ri_full REPLICA IDENTITY FULL;
                CREATE TABLE ts_ri_index (id int PRIMARY KEY, code text NOT NULL, v text);
                CREATE UNIQUE INDEX ts_ri_index_code ON ts_ri_index (code);
                ALTER TABLE ts_ri_index REPLICA IDENTITY USING INDEX ts_ri_index_code;
                CREATE TABLE ts_ri_none (id int, v text);
                INSERT INTO ts_ri_full VALUES (1, 'a');
                INSERT INTO ts_ri_index VALUES (1, 'x', 'a');
                INSERT INTO ts_ri_none VALUES (1, 'a');
                CREATE PUBLICATION ts_ri_pub FOR TABLE ts_ri_full, ts_ri_index, ts_ri_none WITH (publish = 'insert');");

            await Db.CreateSlotAsync("ts_ri_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_ri", publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_ri_slot") == "public.ts_ri_full:ready,public.ts_ri_index:ready,public.ts_ri_none:ready", "the tables ready");

                await Db.ExecuteAsync(@"
                    INSERT INTO ts_ri_full VALUES (2, 'b');
                    INSERT INTO ts_ri_index VALUES (2, 'y', 'b');
                    INSERT INTO ts_ri_none VALUES (2, 'b');");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 6, "the streamed rows");
            }

            string Keys(string table) => Describe(publisher.Messages.Where(m => m.Table == table));

            // FULL: every column, USING INDEX: the index columns, no primary key: none
            Assert.AreEqual("C[1,\"a\"] I[2,\"b\"]", Keys("public.ts_ri_full"));
            Assert.AreEqual("C[\"x\"] I[\"y\"]", Keys("public.ts_ri_index"));
            Assert.AreEqual("C I", Keys("public.ts_ri_none"));
        }

        [TestMethod]
        [DataRow("ts_ty", JsonWriteMode.Compact,
            """["public.ts_ty",["id",1,23,-1,null,1],["mood",0,MOOD,-1,"ts_ty_mood",0],["moods",0,MOODS,-1,"_ts_ty_mood",0],["ints",0,INTS,-1,"_int4",0],["code",0,CODE,-1,"text",0],["t",0,25,-1,null,0]]""",
            """["public.ts_ty",["id",1,23],["mood",0,MOOD,-1,"ts_ty_mood"],["moods",0,MOODS,-1,"_ts_ty_mood"],["ints",0,INTS,-1,"_int4"],["code",0,CODE,-1,"text"],["t",0,25]]""")]
        [DataRow("ts_tyd", JsonWriteMode.Default,
            """{"tableName":"public.ts_tyd","columns":[{"name":"id","isKey":true,"dataType":23,"notNull":true},{"name":"mood","isKey":false,"dataType":MOOD,"typeName":"ts_ty_mood","notNull":false},""" +
            """{"name":"moods","isKey":false,"dataType":MOODS,"typeName":"_ts_ty_mood","notNull":false},{"name":"ints","isKey":false,"dataType":INTS,"typeName":"_int4","notNull":false},""" +
            """{"name":"code","isKey":false,"dataType":CODE,"typeName":"text","notNull":false},{"name":"t","isKey":false,"dataType":25,"notNull":false}]}""",
            """{"tableName":"public.ts_tyd","columns":[{"name":"id","isKey":true,"dataType":23},{"name":"mood","isKey":false,"dataType":MOOD,"typeName":"ts_ty_mood"},""" +
            """{"name":"moods","isKey":false,"dataType":MOODS,"typeName":"_ts_ty_mood"},{"name":"ints","isKey":false,"dataType":INTS,"typeName":"_int4"},""" +
            """{"name":"code","isKey":false,"dataType":CODE,"typeName":"text"},{"name":"t","isKey":false,"dataType":25}]}""")]
        public async Task Schema_should_have_the_name_of_a_type_that_is_not_built_in_in_the_copy_and_the_stream(string name, JsonWriteMode writeMode, string expectedCopy, string expected)
        {
            // a domain has the name of its base type, as pgoutput sends it, also a domain of a domain
            await Db.ExecuteAsync($@"
                DO $$ BEGIN
                    CREATE TYPE ts_ty_mood AS ENUM ('sad', 'happy');
                    CREATE DOMAIN ts_ty_ints AS int[];
                    CREATE DOMAIN ts_ty_code0 AS text;
                    CREATE DOMAIN ts_ty_code AS ts_ty_code0;
                EXCEPTION WHEN duplicate_object THEN NULL; END $$;
                CREATE TABLE {name} (id int PRIMARY KEY, mood ts_ty_mood, moods ts_ty_mood[], ints ts_ty_ints, code ts_ty_code, t text);
                INSERT INTO {name} VALUES (1, 'sad', '{{sad,happy}}', '{{1,2}}', 'a', 'b');
                CREATE PUBLICATION {name}_pub FOR TABLE {name};");

            await Db.CreateSlotAsync($"{name}_slot");

            foreach (var (token, type) in new[] { ("MOODS", "ts_ty_mood[]"), ("MOOD", "ts_ty_mood"), ("INTS", "ts_ty_ints"), ("CODE", "ts_ty_code") })
            {
                var oid = (await Db.ScalarAsync<uint>($"SELECT '{type}'::regtype::oid")).ToString();

                expected = expected.Replace(token, oid);
                expectedCopy = expectedCopy.Replace(token, oid);
            }

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder(name, publisher).WithJsonOptions(options => options.WriteMode = writeMode)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync($"{name}_slot") == $"public.{name}:ready", "the table ready");

                await Db.ExecuteAsync($"INSERT INTO {name} VALUES (2, 'happy', '{{happy}}', '{{3}}', 'c', 'd')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 2, "the streamed row");
            }

            var property = writeMode == JsonWriteMode.Compact ? "s" : "schema";

            var schemas = publisher.Messages.Select(m =>
            {
                using var json = JsonDocument.Parse(m.Json);

                return json.RootElement.GetProperty("c").GetString() + ":" +
                    (json.RootElement.TryGetProperty(property, out var schema) ? schema.GetRawText() : "-");
            }).ToArray();

            // the copy and the stream send the same schema, the copy with NOT NULL besides (pgoutput does not send it)
            CollectionAssert.AreEqual(new[] { $"C:{expectedCopy}", $"I:{expected}" }, schemas);
        }

        [TestMethod]
        public async Task Copied_schema_should_tell_the_columns_with_a_validated_not_null_constraint()
        {
            // a NOT VALID constraint (PostgreSQL 18) can leave nulls in the rows, and a column of a NOT NULL domain can
            // still read as null: neither counts
            var notValid = Containers.PgMajorVersion >= 18;

            await Db.ExecuteAsync($@"
                DO $$ BEGIN
                    CREATE DOMAIN ts_nn_text AS text NOT NULL;
                EXCEPTION WHEN duplicate_object THEN NULL; END $$;
                CREATE TABLE ts_nn (id int PRIMARY KEY, a text NOT NULL, b text, c text, d ts_nn_text,
                                    e int GENERATED ALWAYS AS IDENTITY);
                INSERT INTO ts_nn (id, a, c, d) VALUES (1, 'a', 'c', 'd');
                {(notValid ? "ALTER TABLE ts_nn ADD CONSTRAINT ts_nn_c NOT NULL c NOT VALID;" : "")}
                CREATE PUBLICATION ts_nn_pub FOR TABLE ts_nn;");

            await Db.CreateSlotAsync("ts_nn_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_nn", publisher).WithJsonOptions(options => options.WriteMode = JsonWriteMode.Compact)))
            {
                await Wait.UntilAsync(() => publisher.Messages.Count >= 1, "the copied row");
            }

            using var json = JsonDocument.Parse(publisher.Messages[0].Json);

            var notNull = json.RootElement.GetProperty("s").EnumerateArray().Skip(1)
                .Select(column => $"{column[0].GetString()}:{column[5].GetInt32()}");

            Assert.AreEqual("id:1 a:1 b:0 c:0 d:0 e:1", string.Join(" ", notNull));
        }

        [TestMethod]
        public async Task Copy_should_apply_the_row_filter_and_the_column_list()
        {
            Containers.RequirePg(15, "Row filters and column lists");

            await Db.ExecuteAsync(@"
                CREATE TABLE ts_flt (id int PRIMARY KEY, v text, secret text);
                INSERT INTO ts_flt VALUES (1, 'a', 'x'), (2, '', 'x'), (3, NULL, 'x');
                CREATE PUBLICATION ts_flt_pub FOR TABLE ts_flt (id, v) WHERE (id > 1);");

            await Db.CreateSlotAsync("ts_flt_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_flt", publisher).WithJsonOptions(options => options.WriteNulls = true)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_flt_slot") == "public.ts_flt:ready", "the table ready");

                await Db.ExecuteAsync("INSERT INTO ts_flt VALUES (4, 'd', 'x')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 3, "the streamed row");
            }

            var rows = publisher.Messages.Select(m =>
            {
                using var json = JsonDocument.Parse(m.Json);

                return json.RootElement.GetProperty("r").GetRawText();
            }).ToArray();

            // an empty string in the last column, a null, and the same columns from the stream
            CollectionAssert.AreEqual(new[] { "{\"id\":2,\"v\":\"\"}", "{\"id\":3,\"v\":null}", "{\"id\":4,\"v\":\"d\"}" }, rows);
        }

        [TestMethod]
        [DataRow("ts_part", false, "public.ts_part_eu[1,\"eu\"] public.ts_part_us[2,\"us\"]", "public.ts_part_eu[3,\"eu\"]")]
        [DataRow("ts_root", true, "public.ts_root[1,\"eu\"] public.ts_root[2,\"us\"]", "public.ts_root[3,\"eu\"]")]
        public async Task Partitioned_table_should_be_copied_and_streamed_under_the_published_name(string name, bool viaRoot, string copied, string streamed)
        {
            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int, region text, v text, PRIMARY KEY (id, region)) PARTITION BY LIST (region);
                CREATE TABLE {name}_eu PARTITION OF {name} FOR VALUES IN ('eu');
                CREATE TABLE {name}_us PARTITION OF {name} FOR VALUES IN ('us');
                INSERT INTO {name} VALUES (1, 'eu', 'a'), (2, 'us', 'b');
                CREATE PUBLICATION {name}_pub FOR TABLE {name} WITH (publish_via_partition_root = {viaRoot});");

            await Db.CreateSlotAsync($"{name}_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder(name, publisher)))
            {
                // the partitions are synced one by one, or the root as one table
                await Wait.UntilAsync(async () => (await Db.TableStatesAsync($"{name}_slot")).Split(',').All(s => s.EndsWith(":ready")) && publisher.Messages.Count >= 2, "the copy");

                await Db.ExecuteAsync($"INSERT INTO {name} VALUES (3, 'eu', 'c')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 3, "the streamed row");
            }

            var messages = publisher.Messages;

            Assert.AreEqual(copied, string.Join(" ", messages.Take(2).Select(m => m.Table + m.Key).OrderBy(x => x)));
            Assert.AreEqual(streamed, messages[2].Table + messages[2].Key);
            Assert.AreEqual("C C I", string.Join(" ", messages.Select(ChangeType)));

            var expectedStates = viaRoot ? $"public.{name}:ready" : $"public.{name}_eu:ready,public.{name}_us:ready";

            Assert.AreEqual(expectedStates, await Db.TableStatesAsync($"{name}_slot"));
        }

        [TestMethod]
        public async Task Temporary_slot_should_copy_and_then_stream()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE ts_tmp (id int PRIMARY KEY, v text);
                INSERT INTO ts_tmp VALUES (1, 'a'), (2, 'b');
                CREATE PUBLICATION ts_tmp_pub FOR TABLE ts_tmp;");

            var publisher = new CollectingPublisherFactory();

            var builder = CreateBuilder("ts_tmp", publisher).WithPgReplicationSlot("ts_tmp_slot", useTemporarySlot: true);

            await using (new RunningListener(builder))
            {
                await Wait.UntilAsync(() => publisher.Messages.Count >= 2, "the copied rows");

                // published by the sync worker or by the main stream, depending on where the handover is
                await Db.ExecuteAsync("INSERT INTO ts_tmp VALUES (3, 'c')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 3, "the streamed row");

                await Db.ExecuteAsync("INSERT INTO ts_tmp VALUES (4, 'd')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 4, "the second streamed row");
            }

            Assert.AreEqual("C[1] C[2] I[3] I[4]", Describe(publisher.Messages));
            Assert.AreEqual("", await Db.TableStatesAsync("ts_tmp_slot"));
        }

        /// <summary>
        /// Leaves a table the way a listener that was stopped in the given state leaves it: with a sync slot,
        /// and with a row inserted after the slot was created.
        /// </summary>
        private static async Task<CollectingPublisherFactory> PrepareStoppedSyncAsync(string name, string state)
        {
            await Db.ExecuteAsync($@"
                CREATE TABLE {name} (id int PRIMARY KEY, v text);
                INSERT INTO {name} VALUES (1, 'a'), (2, 'b');
                CREATE PUBLICATION {name}_pub FOR TABLE {name};");

            await Db.CreateSlotAsync($"{name}_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder(name, publisher, copyData: false)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync($"{name}_slot") == $"public.{name}:ready", "the table state");
            }

            await Db.ExecuteAsync($@"
                UPDATE pgoutput2json.table_sync_state
                SET state = '{state}', lsn = (SELECT lsn FROM pg_create_logical_replication_slot('{name}_slot_sync_' || '{name}'::regclass::oid, 'pgoutput'))
                WHERE slot_name = '{name}_slot';

                INSERT INTO {name} VALUES (3, 'c');");

            return publisher;
        }

        private static Task<long> CountSyncSlotsAsync(string name)
        {
            return Db.ScalarAsync<long>($"SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE '{name}_slot_sync_%'");
        }

        [TestMethod]
        public async Task Sync_stopped_after_the_copy_should_resume_from_its_slot()
        {
            var publisher = await PrepareStoppedSyncAsync("ts_copied", "copied");

            await using (new RunningListener(CreateBuilder("ts_copied", publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_copied_slot") == "public.ts_copied:ready", "the table ready");
                await Wait.UntilAsync(async () => await CountSyncSlotsAsync("ts_copied") == 0, "the sync slot dropped");

                await Db.ExecuteAsync("INSERT INTO ts_copied VALUES (4, 'd')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 2, "the streamed row");
            }

            // no copy: only what happened after the sync slot was created, once
            Assert.AreEqual("I[3] I[4]", Describe(publisher.Messages));
            Assert.IsTrue(publisher.Messages[0].IsTableSync);
            Assert.IsFalse(publisher.Messages[1].IsTableSync);
        }

        /// <summary>
        /// The sync worker streams the table's transactions from its slot with the same rule: with
        /// ConfirmOnTransactionBoundary its batches end at commits.
        /// </summary>
        [TestMethod]
        public async Task Sync_worker_should_confirm_on_transaction_boundaries_with_the_option()
        {
            // stopped during the copy: the table is copied again, then the slot sends its transactions since the first
            // copy: row 3 on its own, then 5 rows in one, then 3 of one row each
            var publisher = await PrepareStoppedSyncAsync("ts_txb", "copying");

            await Db.ExecuteAsync("INSERT INTO ts_txb SELECT i, 'tx' FROM generate_series(4, 8) i");

            for (var i = 9; i <= 11; i++) await Db.ExecuteAsync($"INSERT INTO ts_txb VALUES ({i}, 'single')");

            var before = publisher.PublisherCount;

            // the copy waits until the main stream is past the inserts: the handover, asked for after the copy, is then
            // after them, and the worker streams all of them
            var afterInserts = await Db.ScalarAsync<NpgsqlTypes.NpgsqlLogSequenceNumber>("SELECT pg_current_wal_insert_lsn()");
            var held = false;

            publisher.OnPublish = message =>
            {
                if (!message.IsTableSync || held) return;

                held = true;

                var waited = System.Diagnostics.Stopwatch.StartNew();

                while (Db.ScalarAsync<NpgsqlTypes.NpgsqlLogSequenceNumber>("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 'ts_txb_slot'").GetAwaiter().GetResult() < afterInserts
                       && waited.Elapsed < TimeSpan.FromSeconds(30))
                {
                    Thread.Sleep(50);
                }
            };

            await using (new RunningListener(CreateBuilder("ts_txb", publisher).WithBatchSize(2).WithConfirmOnTransactionBoundary()))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_txb_slot") == "public.ts_txb:ready", "the table ready");
            }

            var worker = publisher.Messages.Where(m => m.IsTableSync).ToList();
            var copied = worker.TakeWhile(m => m.Json.StartsWith("{\"c\":\"C\"")).Count();

            Assert.AreEqual(11, copied);
            Assert.AreEqual("I[3] I[4] I[5] I[6] I[7] I[8] I[9] I[10] I[11]", Describe(worker.Skip(copied)));
            Assert.IsTrue(worker[0].Publisher > before);

            // the copy is confirmed in batches of 2 (a copy is not a transaction); then row 3 and the 5 rows, whose batch
            // was full at their second row, two transactions of one row, and the last one at the handover
            var batches = publisher.ConfirmedBatchesOf(worker[0].Publisher);
            var copyBatches = 0;

            for (var sum = 0; sum < copied; copyBatches++) sum += batches[copyBatches];

            CollectionAssert.AreEqual(new[] { 6, 2, 1 }, batches.Skip(copyBatches).ToList(), string.Join(" ", batches));
        }

        private const string ChunkTable = @"
            CREATE TABLE NAME (id int PRIMARY KEY, v text) WITH (fillfactor = 10);
            CREATE PUBLICATION NAME_pub FOR TABLE NAME;";

        private const string ChunkPartitionedTable = @"
            CREATE TABLE NAME (id int PRIMARY KEY, v text) PARTITION BY RANGE (id);
            CREATE TABLE NAME_a PARTITION OF NAME FOR VALUES FROM (1) TO (2001) PARTITION BY RANGE (id);
            CREATE TABLE NAME_a1 PARTITION OF NAME_a FOR VALUES FROM (1) TO (1001) WITH (fillfactor = 10);
            CREATE TABLE NAME_a2 PARTITION OF NAME_a FOR VALUES FROM (1001) TO (2001) WITH (fillfactor = 10);
            CREATE TABLE NAME_b PARTITION OF NAME FOR VALUES FROM (2001) TO (3001) WITH (fillfactor = 10);
            CREATE PUBLICATION NAME_pub FOR TABLE NAME WITH (publish_via_partition_root = true);";

        /// <summary>
        /// Copies 3000 rows in chunks of about 200 (10 pages, with a low fill factor) and returns the published messages.
        /// A table published through its root is copied partition by partition, also below a partition.
        /// </summary>
        private static async Task<List<PublishedMessage>> CopyInChunksAsync(string name, string setupSql, int workers, CollectingPublisherFactory publisher)
        {
            await Db.ExecuteAsync(setupSql.Replace("NAME", name) + $"INSERT INTO {name} SELECT i, 'copy' FROM generate_series(1, 3000) i;");

            await Db.CreateSlotAsync($"{name}_slot");

            var pagesPerChunk = TableCopy.PagesPerChunk;

            TableCopy.PagesPerChunk = 10;

            try
            {
                var builder = CreateBuilder(name, publisher)
                    .WithInitialDataCopy(true, 2, workers)
                    .WithReconnectDelay(TimeSpan.FromMilliseconds(200));

                await using (new RunningListener(builder))
                {
                    await Wait.UntilAsync(async () => await Db.TableStatesAsync($"{name}_slot") == $"public.{name}:ready", "the table ready");
                }
            }
            finally
            {
                TableCopy.PagesPerChunk = pagesPerChunk;
            }

            var messages = publisher.Messages;

            Assert.IsTrue(messages.All(m => m.Table == $"public.{name}"), "the rows are published under the published name");
            Assert.AreEqual(3000, messages.Select(m => m.Key).Distinct().Count());

            return messages;
        }

        [TestMethod]
        [DataRow("ts_par", ChunkTable)]
        [DataRow("ts_parp", ChunkPartitionedTable)]
        public async Task Parallel_copy_should_copy_every_row_once_with_a_publisher_per_worker(string name, string setupSql)
        {
            // a chunk takes a while, so that every worker gets some
            var publisher = new CollectingPublisherFactory { SyncConfirmDelay = TimeSpan.FromMilliseconds(50) };

            var messages = await CopyInChunksAsync(name, setupSql, 4, publisher);

            Assert.AreEqual(3000, messages.Count);

            // the main stream, the sync worker, and three more copy workers, which all copy chunks
            Assert.AreEqual(5, publisher.PublisherCount);
            Assert.AreEqual(4, messages.Select(m => m.Publisher).Distinct().Count());

            AssertSchemaFirst(messages);
        }

        [TestMethod]
        [DataRow("ts_chunk", ChunkTable, 1)]
        [DataRow("ts_chunkp", ChunkPartitionedTable, 1)]
        [DataRow("ts_chunk4", ChunkTable, 4)]
        [DataRow("ts_chunkp4", ChunkPartitionedTable, 4)]
        public async Task Failed_output_during_the_copy_should_continue_from_the_chunks_it_was_in(string name, string setupSql, int workers)
        {
            var copied = 0;

            // the output fails once, in the middle of the copy
            var publisher = new CollectingPublisherFactory
            {
                OnPublish = message =>
                {
                    if (message.IsTableSync && Interlocked.Increment(ref copied) == 1500) throw new Exception("the output is down");
                },
            };

            var messages = await CopyInChunksAsync(name, setupSql, workers, publisher);

            // only the rows of the chunks the workers were in are published again, not the 1499 before the error
            var again = messages.Count - 3000;

            Assert.IsTrue(again > 0 && again < 300 * workers, $"{again} rows were published again");

            AssertSchemaFirst(messages);
        }

        /// <summary>
        /// Every publisher gets the schema with its first row, also a new one after an error. A worker that
        /// starts when the other ones have taken all the chunks publishes nothing.
        /// </summary>
        private static void AssertSchemaFirst(List<PublishedMessage> messages)
        {
            foreach (var group in messages.GroupBy(m => m.Publisher))
            {
                var schemas = group.Select((m, i) => (Index: i, HasSchema: m.Json.Contains("\"schema\":"))).Where(m => m.HasSchema).Select(m => m.Index);

                CollectionAssert.AreEqual(new[] { 0 }, schemas.ToArray(), $"the schema of publisher {group.Key}");
            }
        }

        [TestMethod]
        public async Task Child_of_an_inheritance_tree_should_be_copied_only_as_its_own_table()
        {
            // a publication of the parent publishes the child as a table of its own
            await Db.ExecuteAsync(@"
                CREATE TABLE ts_inh (id int PRIMARY KEY, v text);
                CREATE TABLE ts_inh_child (x int) INHERITS (ts_inh);
                INSERT INTO ts_inh VALUES (1, 'parent');
                INSERT INTO ts_inh_child VALUES (2, 'child', 0);
                CREATE PUBLICATION ts_inh_pub FOR TABLE ts_inh;");

            await Db.CreateSlotAsync("ts_inh_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_inh", publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_inh_slot") == "public.ts_inh:ready,public.ts_inh_child:ready", "the tables ready");
            }

            // the child does not inherit the primary key, so it has no key
            CollectionAssert.AreEquivalent(new[] { "public.ts_inh:parent", "public.ts_inh_child:child" },
                publisher.Messages.Select(m => $"{m.Table}:{JsonDocument.Parse(m.Json).RootElement.GetProperty("r").GetProperty("v").GetString()}").ToArray());
        }

        [TestMethod]
        public async Task Sync_stopped_during_the_copy_should_copy_again_and_stream_from_its_slot()
        {
            var publisher = await PrepareStoppedSyncAsync("ts_copying", "copying");

            await using (new RunningListener(CreateBuilder("ts_copying", publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_copying_slot") == "public.ts_copying:ready", "the table ready");
                await Wait.UntilAsync(async () => await CountSyncSlotsAsync("ts_copying") == 0, "the sync slot dropped");

                await Db.ExecuteAsync("INSERT INTO ts_copying VALUES (4, 'd')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 5, "the streamed row");
            }

            // the table again from a new snapshot, then the slot's changes since the snapshot of the first copy:
            // row 3 was inserted after it, so it comes again, after its copied row
            Assert.AreEqual("C[1] C[2] C[3] I[3] I[4]", Describe(publisher.Messages));
            Assert.IsTrue(publisher.Messages[3].IsTableSync);
            Assert.IsFalse(publisher.Messages[4].IsTableSync);
        }

        [TestMethod]
        public async Task Listener_stopped_during_the_copy_should_copy_again_and_end_in_the_same_rows()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE ts_stop (id int PRIMARY KEY, v text);
                INSERT INTO ts_stop SELECT i, 'copy' FROM generate_series(1, 2000) i;
                CREATE PUBLICATION ts_stop_pub FOR TABLE ts_stop;");

            await Db.CreateSlotAsync("ts_stop_slot");

            var publisher = new CollectingPublisherFactory { SyncConfirmDelay = TimeSpan.FromMilliseconds(100) };

            await using (new RunningListener(CreateBuilder("ts_stop", publisher)))
            {
                await Wait.UntilAsync(() => publisher.Messages.Count >= 300, "a part of the copy");
            }

            Assert.AreEqual("public.ts_stop:copying", await Db.TableStatesAsync("ts_stop_slot"));
            Assert.IsTrue(publisher.Messages.Count < 2000, "the copy was not interrupted");

            var firstCopy = Apply(publisher.Messages, "public.ts_stop");

            Assert.IsTrue(Enumerable.Range(1, 20).All(firstCopy.ContainsKey), "the first copy published rows 1 to 20");

            // changes between the two attempts, also of rows the first copy published: deleted, and moved to another key
            await Db.ExecuteAsync(@"
                UPDATE ts_stop SET v = 'changed' WHERE id BETWEEN 11 AND 20;
                DELETE FROM ts_stop WHERE id <= 5;
                UPDATE ts_stop SET id = 2006 WHERE id = 6;
                DELETE FROM ts_stop WHERE id > 1990;
                INSERT INTO ts_stop VALUES (3000, 'new');");

            publisher.SyncConfirmDelay = TimeSpan.Zero;

            await using (new RunningListener(CreateBuilder("ts_stop", publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_stop_slot") == "public.ts_stop:ready", "the table ready");
                await Wait.UntilAsync(async () => await CountSyncSlotsAsync("ts_stop") == 0, "the sync slot dropped");
            }

            // the sync slot of the first copy sends the deletes and the key change after the second copy:
            // no row of the first copy stays at the output
            AssertSameRows(await ReadTableAsync("ts_stop"), Apply(publisher.Messages, "public.ts_stop"), "ts_stop");

            // also by the keys: the copied rows have the key of the slot's position, so those changes, older than the
            // second copy, still come after its rows
            AssertSameRows(await ReadTableAsync("ts_stop"), ApplyByKey(publisher.Messages, "public.ts_stop"), "ts_stop by key");
        }

        /// <summary>
        /// The sync slot of a table in "copied" is gone, as after a failover to a standby that did not have it: the table
        /// is copied again from a new slot. Its changes since the rows published before were not streamed by anyone, so
        /// they are only in the new copy, whose rows must replace the older ones also at an output that keeps the row with
        /// the highest key. A row deleted in the meantime stays at the output: nothing sends its delete.
        /// </summary>
        [TestMethod]
        public async Task Lost_sync_slot_should_copy_again_with_rows_that_replace_the_published_ones()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE ts_lost (id int PRIMARY KEY, v text);
                INSERT INTO ts_lost VALUES (1, 'a'), (2, 'b'), (3, 'c');
                CREATE PUBLICATION ts_lost_pub FOR TABLE ts_lost;");

            await Db.CreateSlotAsync("ts_lost_slot");

            var publisher = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_lost", publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_lost_slot") == "public.ts_lost:ready", "the table ready");

                await Db.ExecuteAsync("UPDATE ts_lost SET v = 'streamed' WHERE id IN (1, 2)");

                await Wait.UntilAsync(() => publisher.Messages.Count(m => m.Json.Contains("streamed")) == 2, "the streamed updates");
            }

            // the state as a standby has it after a failover: "copied", from before the sync was handed over, without the slot
            await Db.ExecuteAsync(@"
                UPDATE ts_lost SET v = 'while down' WHERE id = 1;
                DELETE FROM ts_lost WHERE id = 2;
                UPDATE pgoutput2json.table_sync_state SET state = 'copied' WHERE slot_name = 'ts_lost_slot';");

            Assert.AreEqual(0L, await CountSyncSlotsAsync("ts_lost"));

            var before = publisher.Messages.Count;

            await using (new RunningListener(CreateBuilder("ts_lost", publisher)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_lost_slot") == "public.ts_lost:ready", "the table ready again");
                await Wait.UntilAsync(async () => await CountSyncSlotsAsync("ts_lost") == 0, "the sync slot dropped");
            }

            var messages = publisher.Messages;

            // copied again: the rows that are there (row 1 in another place since its updates), none of the changes from
            // the main stream, which skipped the table
            CollectionAssert.AreEquivalent(new[] { "C[1]", "C[3]" }, Describe(messages.Skip(before)).Split(' '));

            // the new copy's rows come after everything published before, by their keys too
            var expected = await ReadTableAsync("ts_lost");

            expected[2] = "streamed";

            AssertSameRows(expected, Apply(messages, "public.ts_lost"), "ts_lost");
            AssertSameRows(expected, ApplyByKey(messages, "public.ts_lost"), "ts_lost by key");
        }

        [TestMethod]
        public async Task Copy_turned_off_should_stream_the_unsynced_table_and_drop_its_sync_slot()
        {
            var publisher = await PrepareStoppedSyncAsync("ts_off", "copied");

            await using (new RunningListener(CreateBuilder("ts_off", publisher, copyData: false)))
            {
                await Db.ExecuteAsync("INSERT INTO ts_off VALUES (4, 'd')");

                await Wait.UntilAsync(() => publisher.Messages.Count >= 2, "the streamed rows");
            }

            Assert.AreEqual("I[3] I[4]", Describe(publisher.Messages));
            Assert.IsFalse(publisher.Messages[0].IsTableSync);
            Assert.AreEqual(0L, await CountSyncSlotsAsync("ts_off"));

            // still to be copied if the copy is turned on again
            Assert.AreEqual("public.ts_off:init", await Db.TableStatesAsync("ts_off_slot"));
        }

        [TestMethod]
        public async Task Second_listener_on_a_slot_in_use_should_not_start_a_sync()
        {
            await Db.ExecuteAsync(@"
                CREATE TABLE ts_busy_a (id int PRIMARY KEY, v text);
                CREATE TABLE ts_busy_b (id int PRIMARY KEY, v text);
                INSERT INTO ts_busy_b VALUES (1, 'b');
                CREATE PUBLICATION ts_busy_pub FOR TABLE ts_busy_a;");

            await Db.CreateSlotAsync("ts_busy_slot");

            using var logs = new CollectingLoggerFactory();

            var first = new CollectingPublisherFactory();
            var second = new CollectingPublisherFactory();

            await using (new RunningListener(CreateBuilder("ts_busy", first)))
            {
                await Wait.UntilAsync(async () => await Db.TableStatesAsync("ts_busy_slot") == "public.ts_busy_a:ready", "the table ready");
                await Wait.UntilAsync(async () => await Db.ScalarAsync<bool>("SELECT active FROM pg_replication_slots WHERE slot_name = 'ts_busy_slot'"), "the slot in use");

                // the first listener does not know the table yet, and the second one must leave it alone
                await Db.ExecuteAsync("ALTER PUBLICATION ts_busy_pub ADD TABLE ts_busy_b");

                await using (new RunningListener(CreateBuilder("ts_busy", second).WithLoggerFactory(logs)))
                {
                    await Wait.UntilAsync(() => logs.Contains(LogLevel.Warning, "Slot taken"), "the second listener to give up");
                }
            }

            Assert.AreEqual(0, second.Messages.Count);
            Assert.AreEqual("public.ts_busy_a:ready", await Db.TableStatesAsync("ts_busy_slot"));
        }
    }
}
