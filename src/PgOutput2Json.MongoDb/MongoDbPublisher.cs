using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;

namespace PgOutput2Json.MongoDb
{
    public class MongoDbPublisher : MessagePublisher
    {
        private readonly MongoDbPublisherOptions _options;
        private readonly ILogger<MongoDbPublisher>? _logger;


        private MongoClient? _client;
        private IMongoDatabase? _db;

        private readonly Dictionary<string, List<ColumnInfo>> _tableColumns = [];

        private readonly List<BulkWriteModel> _batch = new(1000);

        // the JSON of the messages in the batch, about what it takes
        private long _batchBytes;

        /// <summary>
        /// The writes collected before they are sent, besides the confirm: the batch size, set by the factory.
        /// </summary>
        internal int MaxBufferedRows { get; init; } = int.MaxValue;

        private readonly Utf8Buffer _utf8 = new();

        private string _tableName = "";
        private string _schemaName = "";
        private string _relationName = "";

        // the collection of each PostgreSQL table (GetTableName), shared by the publishers of the factory
        internal TargetNames Names { get; init; }

        /// <summary>The collection of the table of the current message.</summary>
        private string CollectionName() => Names.Get(_tableName, _schemaName, _relationName);

        private readonly Dictionary<string, string> _namespaces = [];

        // the values of the row and of the key of the change being written
        private JsonElement[] _row = [];
        private JsonElement[] _key = [];

        /// <summary>
        /// The values of a JSON array, in an array of exactly their number, reused while that number stays.
        /// </summary>
        private static JsonElement[] ReadValues(JsonElement array, ref JsonElement[] values)
        {
            var length = array.GetArrayLength();

            if (values.Length != length) values = new JsonElement[length];

            var i = 0;

            foreach (var value in array.EnumerateArray()) values[i++] = value;

            return values;
        }
        // the whole deduplication key of the last change, saved with the batch
        private StorePosition _lastPosition;

        public MongoDbPublisher(MongoDbPublisherOptions options, ILogger<MongoDbPublisher>? logger)
        {
            if (string.IsNullOrWhiteSpace(options.SubscriptionName))
            {
                throw new ArgumentException("SubscriptionName must be provided: the store keeps the position of each subscription under its name", nameof(options));
            }

            _options = options;
            Names = new TargetNames(options.GetTableName);
            _logger = logger;
        }

        public override async Task PublishAsync(JsonMessage msg, CancellationToken token)
        {
            var client = await EnsureDatabaseAsync(token).ConfigureAwait(false);

            _tableName = msg.TableName;
            _schemaName = msg.SchemaName;
            _relationName = msg.RelationName;

            var tableName = _tableName;

            using var doc = JsonDocument.Parse(_utf8.Encode(msg.Json));

            await TryParseSchemaAsync(client, tableName, doc, token).ConfigureAwait(false);

            await ParseRowAsync(client, tableName, doc, token).ConfigureAwait(false);

            // the messages of a table sync are behind the main stream - they must not move the saved position
            if (!msg.IsTableSync)
            {
                _lastPosition = StorePosition.Of(msg);
            }

            _batchBytes += msg.Json.Length;

            // a batch larger than the batch size (a large transaction with ConfirmOnTransactionBoundary) or than
            // OutputBuffer.MaxBytes is written in parts; the position only with the last one, in ConfirmAsync
            if (_batch.Count >= MaxBufferedRows || _batchBytes >= OutputBuffer.MaxBytes)
            {
                await client.ConfirmBatchAsync(_options.SubscriptionName, null, _batch, token).ConfigureAwait(false);
                _batch.Clear();
                _batchBytes = 0;
            }
        }

        public override async Task ConfirmAsync(CancellationToken token)
        {
            var db = await EnsureDatabaseAsync(token).ConfigureAwait(false);

            // copied rows have no position (0, 0) - they must not overwrite the replication position
            await db.ConfirmBatchAsync(_options.SubscriptionName, _lastPosition.IsEmpty ? null : _lastPosition, _batch, token).ConfigureAwait(false);

            _batch.Clear();
            _batchBytes = 0;
        }

        public override async Task<(ulong, ulong)> GetLastPublishedWalSeqAsync(CancellationToken token)
        {
            var position = await GetLastPublishedPositionAsync(token).ConfigureAwait(false);

            return (position.TxFinalLsn, position.MessageNo);
        }

        public override async Task<(uint Epoch, uint Timeline, ulong TxFinalLsn, ulong MessageNo)> GetLastPublishedPositionAsync(CancellationToken token)
        {
            var db = await EnsureDatabaseAsync(token).ConfigureAwait(false);

            return (await db.GetPositionAsync(_options.SubscriptionName, token).ConfigureAwait(false)).ToTuple();
        }

        public override ValueTask DisposeAsync()
        {
            _db = null;

            if (_client != null)
            {
                try
                {
                    _client.Dispose();
                }
                catch (Exception ex)
                {
                    _logger?.LogError(ex, "Failed disposing MongoDB client");
                }
            }

            _client = null;

            return ValueTask.CompletedTask;
        }

        private async Task ParseRowAsync(IMongoDatabase db, string tableName, JsonDocument doc, CancellationToken token)
        {
            doc.RootElement.TryGetProperty("c", out var changeTypeElement);

            var changeType = changeTypeElement.GetString();

            if (changeType == "M") return; // logical decoding message - carries no table and no row

            if (tableName.Length == 0) throw new Exception($"Missing table name for change type '{changeType}'");

            if (!_tableColumns.TryGetValue(tableName, out var columns))
            {
                columns = await db.GetSchemaAsync(tableName, token).ConfigureAwait(false);

                if (columns != null)
                {
                    _tableColumns[tableName] = columns;
                }
            }

            if (columns == null) throw new Exception("Missing table schema: " + tableName);

            // read once: indexing a JSON array walks it from the start when it has arrays or objects in it
            var keyElement = doc.RootElement.TryGetProperty("k", out var key) && key.ValueKind == JsonValueKind.Array ? ReadValues(key, ref _key) : null;
            var rowElement = doc.RootElement.TryGetProperty("r", out var row) && row.ValueKind == JsonValueKind.Array ? ReadValues(row, ref _row) : [];

            if (!_namespaces.TryGetValue(tableName, out var collectionNamespace))
            {
                _namespaces[tableName] = collectionNamespace = db.GetCollectionNamespace(CollectionName());
            }

            if (changeType != "D" && keyElement != null && MongoDbExtensions.IsKeyChange(columns, keyElement, rowElement))
            {
                await AddKeyChangeAsync(db, collectionNamespace, columns, keyElement, rowElement, token).ConfigureAwait(false);
                return;
            }

            MongoDbExtensions.UpsertOrDelete(_batch, collectionNamespace, columns, changeType, keyElement, rowElement, _options.TimestampTimeZone);
        }

        /// <summary>
        /// An update that moved a row to another key. A replay (a table sync streams again what it published before
        /// a restart) can find a document under the new key already, written by a later copy, and the unique index of
        /// the key allows only one: that one is deleted first, then the document of the old key gets the new key.
        /// Without a document under the old key, the row is written under the new key.
        /// </summary>
        private async Task AddKeyChangeAsync(IMongoDatabase db, string collectionNamespace, List<ColumnInfo> columns, JsonElement[] keyElement, JsonElement[] rowElement, CancellationToken token)
        {
            var timeZone = _options.TimestampTimeZone;

            var oldFilter = MongoDbExtensions.KeyFilter(columns, keyElement, isKeyRow: true, timeZone);
            var newFilter = MongoDbExtensions.KeyFilter(columns, rowElement, isKeyRow: false, timeZone);

            var document = MongoDbExtensions.Document(columns, rowElement, timeZone, out var hasToast);

            if (!hasToast)
            {
                // the old document, if there is one, is replaced by the row; else the row is inserted
                _batch.Add(new BulkWriteDeleteOneModel<BsonDocument>(collectionNamespace, newFilter));
                _batch.Add(new BulkWriteReplaceOneModel<BsonDocument>(collectionNamespace, oldFilter, document, isUpsert: true));
                return;
            }

            // A large value the update did not change is in the old document, if there is one. Else (a replay) the
            // document under the new key keeps its own. Which one it is, is read after writing the rows before it.
            await db.ConfirmBatchAsync(_options.SubscriptionName, null, _batch, token).ConfigureAwait(false);
            _batch.Clear();
            _batchBytes = 0;

            var oldExists = await db.GetCollection<BsonDocument>(CollectionName())
                .CountDocumentsAsync(oldFilter, new CountOptions { Limit = 1 }, token)
                .ConfigureAwait(false) > 0;

            if (oldExists)
            {
                _batch.Add(new BulkWriteDeleteOneModel<BsonDocument>(collectionNamespace, newFilter));
                _batch.Add(new BulkWriteUpdateOneModel<BsonDocument>(collectionNamespace, oldFilter, new BsonDocument("$set", document)));
            }
            else
            {
                _batch.Add(new BulkWriteUpdateOneModel<BsonDocument>(collectionNamespace, newFilter, new BsonDocument("$set", document), isUpsert: true));
            }
        }

        private async Task TryParseSchemaAsync(IMongoDatabase db, string tableName, JsonDocument doc, CancellationToken token)
        {
            if (!doc.RootElement.TryGetProperty("s", out var schemaElement)) return;

            if (schemaElement.ValueKind != JsonValueKind.Array) throw new Exception("Invalid schema - expected array");

            var columns = new List<ColumnInfo>();

            var schemaLength = schemaElement.GetArrayLength();

            for (var i = 1; i < schemaLength; i++)
            {
                var colElement = schemaElement[i];

                var colLength = colElement.GetArrayLength();
                if (colLength >= 3)
                {
                    var name = colElement[0].GetString() ?? string.Empty;
                    colElement[1].TryGetByte(out var isKey);
                    colElement[2].TryGetUInt32(out var dataType);

                    if (colLength < 4 || !colElement[3].TryGetInt32(out var typeModifier))
                    {
                        typeModifier = -1;
                    }

                    var typeName = colLength > 4 ? colElement[4].GetString() : null;

                    columns.Add(new ColumnInfo { Name = name, DataType = dataType, TypeModifier = typeModifier, TypeName = typeName, IsKey = isKey == 1 });
                }
            }

            _tableColumns[tableName] = columns;

            await db.EnsureUniqueKeyIndexAsync(CollectionName(), columns, token).ConfigureAwait(false);

            await db.SetSchemaAsync(tableName, columns, token).ConfigureAwait(false);
        }

        private async Task<IMongoClient> EnsureClientAsync(CancellationToken token)
        {
            if (_client != null) return _client;

            _client = new MongoClient(_options.ClientSettings);

            if (_options.PostConnectionSetup != null)
            {
                await _options.PostConnectionSetup(_client).ConfigureAwait(false);
            }

            return _client;
        }

        private async Task<IMongoDatabase> EnsureDatabaseAsync(CancellationToken token)
        {
            if (_db != null) return _db;

            var client = await EnsureClientAsync(token).ConfigureAwait(false);

            _db = client.GetDatabase(_options.DatabaseName, new MongoDatabaseSettings
            {
                WriteConcern = WriteConcern.WMajority,
                ReadConcern = ReadConcern.Majority,
            });

            return _db;
        }
    }
}
