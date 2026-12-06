using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Npgsql.Replication.PgOutput;
using Npgsql.Replication.PgOutput.Messages;

namespace PgOutput2Json
{
    public class JsonMessage
    {
        /// <summary>The deduplication key, "w" in the JSON: the final LSN of the transaction.</summary>
        public ulong TxFinalLsn { get; internal set; }

        /// <summary>The deduplication key, "n" in the JSON: the number of the change in its transaction.</summary>
        public ulong MessageNo { get; internal set; }

        /// <summary>
        /// The deduplication key, "e" in the JSON: the epoch of the source. It goes up by one when the listener finds
        /// that the source is another cluster (another system identifier), whose positions cannot be compared with
        /// those of the old one. The key is compared in the order epoch, <see cref="Timeline"/>, <see cref="TxFinalLsn"/>, <see cref="MessageNo"/>.
        /// </summary>
        public uint Epoch { get; internal set; }

        /// <summary>
        /// The deduplication key, "tl" in the JSON: the timeline the transaction was committed on, from the timeline
        /// history of the source. A promoted standby starts a new timeline, and can reuse the LSNs of the old primary
        /// after the switch point. 0 for a copied row, like the position.
        /// </summary>
        public uint Timeline { get; internal set; }

        /// <summary>
        /// True for the messages of a table's initial sync: the copied rows, and the changes a sync worker
        /// publishes until the table is handed over to the main stream. They are behind the main stream, so
        /// a publisher that saves its position (see <see cref="IMessagePublisher.GetLastPublishedWalSeqAsync"/>)
        /// must not save the position of these messages.
        /// </summary>
        public bool IsTableSync { get; internal set; }

        public StringBuilder Json { get; internal set; } = new(256);
        /// <summary>schema.table. A schema or a table name with a dot in it is quoted, its double quotes doubled: "x.y".table.</summary>
        public string TableName { get; internal set; } = "";

        /// <summary>The schema of the table, empty for a message that is not a row (a logical decoding message).</summary>
        public string SchemaName { get; internal set; } = "";

        /// <summary>The name of the table without the schema, empty for a message that is not a row (a logical decoding message).</summary>
        public string RelationName { get; internal set; } = "";
        public StringBuilder KeyKolValue { get; internal set; } = new(256);
        public StringBuilder PartitionKolValue { get; internal set; } = new(256);

        public void Clear()
        {
            TxFinalLsn = 0;
            MessageNo = 0;
            Epoch = 0;
            Timeline = 0;
            IsTableSync = false;

            Json.Clear(); 
            TableName = "";
            SchemaName = "";
            RelationName = "";
            KeyKolValue.Clear(); 
            PartitionKolValue.Clear();
        }
    }

    public class JsonWriter
    {
        private StringBuilder JsonBuilder => _result.Json;
        private StringBuilder KeyColValueBuilder => _result.KeyKolValue;
        private StringBuilder PartitionColValueBuilder => _result.PartitionKolValue;

        private readonly JsonOptions _jsonOptions;
        private readonly ReplicationListenerOptions _listenerOptions;

        private readonly JsonMessage _result = new();

        // the names of the types that are not built in, from the Type messages that pgoutput sends before a Relation message
        private readonly Dictionary<uint, string> _typeNames = [];

        public JsonWriter(JsonOptions jsonOptions, ReplicationListenerOptions listenerOptions)
        {
            _jsonOptions = jsonOptions;
            _listenerOptions = listenerOptions;
        }

        /// <summary>
        /// Keeps the name of a type that is not built in, for the schema. For a domain pgoutput sends the name of its base type.
        /// </summary>
        public void AddType(TypeMessage type)
        {
            _typeNames[type.TypeId] = type.Name;
        }

        public async Task<JsonMessage> WriteMessageAsync(ReplicationMessage replMessage, CancellationToken token)
        {
            if (replMessage.Message == null) throw new ArgumentNullException($"{nameof(replMessage)}.{nameof(replMessage.Message)}");

            _result.Clear();

            if (replMessage.Message is InsertMessage insertMsg)
            {
                await WriteTupleAsync(insertMsg,
                                      insertMsg.Relation,
                                      insertMsg.NewRow,
                                      null,
                                      "I",
                                      replMessage,
                                      token)
                    .ConfigureAwait(false);
            }
            else if (replMessage.Message is DefaultUpdateMessage updateMsg)
            {
                await WriteTupleAsync(updateMsg,
                                      updateMsg.Relation,
                                      updateMsg.NewRow,
                                      null,
                                      "U",
                                      replMessage,
                                      token)
                    .ConfigureAwait(false);
            }
            else if (replMessage.Message is FullUpdateMessage fullUpdateMsg)
            {
                await WriteTupleAsync(fullUpdateMsg,
                                      fullUpdateMsg.Relation,
                                      fullUpdateMsg.NewRow,
                                      fullUpdateMsg.OldRow,
                                      "U",
                                      replMessage,
                                      token)
                    .ConfigureAwait(false);
            }
            else if (replMessage.Message is IndexUpdateMessage indexUpdateMsg)
            {
                await WriteTupleAsync(indexUpdateMsg,
                                      indexUpdateMsg.Relation,
                                      indexUpdateMsg.NewRow,
                                      indexUpdateMsg.Key,
                                      "U",
                                      replMessage,
                                      token)
                    .ConfigureAwait(false);
            }
            else if (replMessage.Message is KeyDeleteMessage keyDeleteMsg)
            {
                await WriteTupleAsync(keyDeleteMsg,
                                      keyDeleteMsg.Relation,
                                      null,
                                      keyDeleteMsg.Key,
                                      "D",
                                      replMessage,
                                      token)
                    .ConfigureAwait(false);
            }
            else if (replMessage.Message is FullDeleteMessage fullDeleteMsg)
            {
                await WriteTupleAsync(fullDeleteMsg,
                                      fullDeleteMsg.Relation,
                                      null,
                                      fullDeleteMsg.OldRow,
                                      "D",
                                      replMessage,
                                      token)
                    .ConfigureAwait(false);
            }
            else if (replMessage.Message is LogicalDecodingMessage logicalDecodingMsg)
            {
                await WriteLogicalDecodingMessageAsync(logicalDecodingMsg, replMessage, token).ConfigureAwait(false);
            }
            else
            {
                throw new InvalidOperationException($"Unsupported message: {nameof(replMessage.Message)}");
            }

            _result.TxFinalLsn = replMessage.TransactionFinalLsn;
            _result.MessageNo = replMessage.MessageNo;
            _result.Epoch = replMessage.Epoch;
            _result.Timeline = replMessage.Timeline;

            return _result;
        }

        private async Task WriteLogicalDecodingMessageAsync(LogicalDecodingMessage logicalDecodingMsg, ReplicationMessage replMessage, CancellationToken token)
        {
            JsonBuilder.Append("{\"c\":\"M\""); // change type: message
            JsonBuilder.Append(",\"w\":");
            JsonBuilder.Append(replMessage.TransactionFinalLsn);
            JsonBuilder.Append(",\"n\":");
            JsonBuilder.Append(replMessage.MessageNo);
            JsonBuilder.Append(",\"e\":");
            JsonBuilder.Append(replMessage.Epoch);
            JsonBuilder.Append(",\"tl\":");
            JsonBuilder.Append(replMessage.Timeline);

            if (_jsonOptions.WriteTimestamps)
            {
                if (_jsonOptions.TimestampFormat == TimestampFormat.UnixTimeMilliseconds)
                {
                    JsonBuilder.Append(",\"cts\":");
                    JsonBuilder.Append(new DateTimeOffset(replMessage.CommitTimeStamp).ToUnixTimeMilliseconds());
                    JsonBuilder.Append(",\"mts\":");
                    JsonBuilder.Append(new DateTimeOffset(logicalDecodingMsg.ServerClock).ToUnixTimeMilliseconds());
                }
                else
                {
                    JsonBuilder.Append(",\"cts\":");
                    JsonBuilder.Append(replMessage.CommitTimeStamp.Ticks);
                    JsonBuilder.Append(",\"mts\":");
                    JsonBuilder.Append(logicalDecodingMsg.ServerClock.Ticks);
                }
            }

            JsonBuilder.Append(",\"p\":");
            JsonUtils.WriteText(JsonBuilder, logicalDecodingMsg.Prefix);

            using var reader = new StreamReader(logicalDecodingMsg.Data);
            string data = await reader.ReadToEndAsync(token).ConfigureAwait(false);

            JsonBuilder.Append(",\"d\":");
            JsonUtils.WriteText(JsonBuilder, data);
            JsonBuilder.Append('}');
        }

        private async Task WriteTupleAsync(TransactionalMessage msg,
                                                RelationMessage relation,
                                                ReplicationTuple? newRow,
                                                ReplicationTuple? keyRow,
                                                string changeType,
                                                ReplicationMessage replMessage,
                                                CancellationToken cancellationToken)
        {
            // the joined name, from the listener; strings, which do not change: the relation message is reused by Npgsql and is not kept
            var tableName = replMessage.TableName;

            _result.TableName = tableName;
            _result.SchemaName = relation.Namespace;
            _result.RelationName = relation.RelationName;

            JsonBuilder.Clear();
            JsonBuilder.Append("{\"c\":\"");
            JsonBuilder.Append(changeType);
            JsonBuilder.Append('"');

            JsonBuilder.Append(",\"w\":");
            JsonBuilder.Append(replMessage.TransactionFinalLsn);
            JsonBuilder.Append(",\"n\":");
            JsonBuilder.Append(replMessage.MessageNo);
            JsonBuilder.Append(",\"e\":");
            JsonBuilder.Append(replMessage.Epoch);
            JsonBuilder.Append(",\"tl\":");
            JsonBuilder.Append(replMessage.Timeline);

            if (_jsonOptions.WriteTimestamps)
            {
                if (_jsonOptions.TimestampFormat == TimestampFormat.UnixTimeMilliseconds)
                {
                    JsonBuilder.Append(",\"cts\":");
                    JsonBuilder.Append(new DateTimeOffset(replMessage.CommitTimeStamp).ToUnixTimeMilliseconds());
                    JsonBuilder.Append(",\"mts\":");
                    JsonBuilder.Append(new DateTimeOffset(msg.ServerClock).ToUnixTimeMilliseconds());
                }
                else
                {
                    JsonBuilder.Append(",\"cts\":");
                    JsonBuilder.Append(replMessage.CommitTimeStamp.Ticks);
                    JsonBuilder.Append(",\"mts\":");
                    JsonBuilder.Append(msg.ServerClock.Ticks);
                }
            }

            if (_jsonOptions.WriteTableNames)
            {
                JsonBuilder.Append(",\"t\":\"");
                JsonUtils.EscapeText(JsonBuilder, tableName);
                JsonBuilder.Append('"');
            }

            KeyColValueBuilder.Clear();
            PartitionColValueBuilder.Clear();

            if (!_listenerOptions.IncludedColumns.TryGetValue(tableName, out var includedCols))
            {
                includedCols = null;
            }

            if (!_listenerOptions.PartitionKeyColumns.TryGetValue(tableName, out var partitionKeyFields))
            {
                partitionKeyFields = null;
            }
                
            if (replMessage.HasRelationChanged)
            {
                JsonBuilder.Append(',');
                if (_jsonOptions.WriteMode == JsonWriteMode.Compact)
                {
                    WriteSchemaCompact(relation, tableName, includedCols);
                }
                else
                {
                    WriteSchema(relation, tableName, includedCols);
                }
            }

            if (keyRow != null)
            {
                JsonBuilder.Append(",\"k\":");
                JsonBuilder.Append(_jsonOptions.WriteMode == JsonWriteMode.Compact ? '[' : '{');

                var writeToKeyBuilder = newRow == null; // only write key values if new row is not present (deletes)
                
                await WriteValuesAsync(keyRow, relation, writeToKeyBuilder, includedCols, partitionKeyFields, true, cancellationToken)
                    .ConfigureAwait(false);

                JsonBuilder.Append(_jsonOptions.WriteMode == JsonWriteMode.Compact ? ']' : '}');
            }

            if (newRow != null)
            {
                JsonBuilder.Append(",\"r\":");
                JsonBuilder.Append(_jsonOptions.WriteMode == JsonWriteMode.Compact ? '[' : '{');

                await WriteValuesAsync(newRow, relation, true, includedCols, partitionKeyFields, false, cancellationToken)
                    .ConfigureAwait(false);

                JsonBuilder.Append(_jsonOptions.WriteMode == JsonWriteMode.Compact ? ']' : '}');
            }

            JsonBuilder.Append('}');
        }

        private async Task WriteValuesAsync(ReplicationTuple tuple,
                                            RelationMessage relation,
                                            bool writeToKeyValueBuilder,
                                            IReadOnlyList<string>? includedCols,
                                            IReadOnlyList<string>? partitionKeyFields,
                                            bool isKeyRow,
                                            CancellationToken cancellationToken)
        {
            var i = 0;
            var firstValue = true;

            await foreach (var value in tuple.ConfigureAwait(false))
            {
                var col = relation.Columns[i++];

                var isKeyColumn = (col.Flags & RelationMessage.Column.ColumnFlags.PartOfKey)
                    == RelationMessage.Column.ColumnFlags.PartOfKey;

                // we must write nulls in compact mode to preserve the column indexes (no column names)
                if (value.IsDBNull && !_jsonOptions.WriteNulls && _jsonOptions.WriteMode != JsonWriteMode.Compact)
                {
                    continue;
                }

                if (!IsIncluded(includedCols, col) 
                    || (isKeyRow && !isKeyColumn) 
                    || (!value.IsDBNull && !value.IsUnchangedToastedValue && value.Kind != TupleDataKind.TextValue))
                {
                    if (!value.IsDBNull)
                    {
                        // this is a hack to skip bytes (dispose does the trick)
                        // otherwise, npgsql throws exception
                        await value.Get<string>(cancellationToken)
                            .ConfigureAwait(false);
                    }
                    continue;
                }

                StringBuilder? keyColBuilder = null;

                if (isKeyColumn && writeToKeyValueBuilder)
                {
                    keyColBuilder = KeyColValueBuilder;
                    keyColBuilder.Append(keyColBuilder.Length == 0 ? '[' : ',');
                }

                StringBuilder? partitionKeyBuilder = null;

                // like the key value, the partition key is taken from a single row only - the new row for
                // inserts and updates, the key row for deletes - so an update hashes the same as an insert
                if (writeToKeyValueBuilder && IsPartitionKeyCol(partitionKeyFields, col))
                {
                    partitionKeyBuilder = PartitionColValueBuilder;
                    partitionKeyBuilder.Append(partitionKeyBuilder.Length == 0 ? '[' : ',');
                }

                if (!firstValue)
                {
                    JsonBuilder.Append(',');
                }

                firstValue = false;

                if (_jsonOptions.WriteMode != JsonWriteMode.Compact)
                {
                    // skip property name writing if we are in compact mode

                    JsonBuilder.Append('"');
                    JsonUtils.EscapeText(JsonBuilder, col.ColumnName);
                    JsonBuilder.Append('"');
                    JsonBuilder.Append(':');
                }

                if (value.IsUnchangedToastedValue)
                {
                    JsonBuilder.Append("\"__TOAST__\"");
                    keyColBuilder?.Append("\"__TOAST__\"");
                }
                else if (value.IsDBNull)
                {
                    JsonBuilder.Append("null");
                    keyColBuilder?.Append("null");
                }
                else if (value.Kind == TupleDataKind.TextValue)
                {
                    var pgOid = (PgOid)col.DataTypeId;

                    var colValue = await value.Get<string>(cancellationToken)
                        .ConfigureAwait(false);

                    if (pgOid.IsNumber())
                    {
                        JsonUtils.WriteNumber(JsonBuilder, colValue);
                        if (keyColBuilder != null) JsonUtils.WriteNumber(keyColBuilder, colValue);
                        if (partitionKeyBuilder != null) JsonUtils.WriteNumber(partitionKeyBuilder, colValue);
                    }
                    else if (pgOid.IsBoolean())
                    {
                        JsonUtils.WriteBoolean(JsonBuilder, colValue);
                        if (keyColBuilder != null) JsonUtils.WriteBoolean(keyColBuilder, colValue);
                        if (partitionKeyBuilder != null) JsonUtils.WriteBoolean(partitionKeyBuilder, colValue);
                    }
                    else if (pgOid.IsByte())
                    {
                        JsonUtils.WriteByte(JsonBuilder, colValue);
                        if (keyColBuilder != null) JsonUtils.WriteByte(keyColBuilder, colValue);
                        if (partitionKeyBuilder != null) JsonUtils.WriteByte(partitionKeyBuilder, colValue);
                    }
                    else if (pgOid.IsArrayOfNumber())
                    {
                        JsonUtils.WriteArrayOfNumber(JsonBuilder, colValue);
                        if (keyColBuilder != null) JsonUtils.WriteArrayOfNumber(keyColBuilder, colValue);
                        if (partitionKeyBuilder != null) JsonUtils.WriteArrayOfNumber(partitionKeyBuilder, colValue);
                    }
                    else if (pgOid.IsArrayOfByte())
                    {
                        JsonUtils.WriteArrayOfByte(JsonBuilder, colValue);
                        if (keyColBuilder != null) JsonUtils.WriteArrayOfByte(keyColBuilder, colValue);
                        if (partitionKeyBuilder != null) JsonUtils.WriteArrayOfByte(partitionKeyBuilder, colValue);
                    }
                    else if (pgOid.IsArrayOfBoolean())
                    {
                        JsonUtils.WriteArrayOfBoolean(JsonBuilder, colValue);
                        if (keyColBuilder != null) JsonUtils.WriteArrayOfBoolean(keyColBuilder, colValue);
                        if (partitionKeyBuilder != null) JsonUtils.WriteArrayOfBoolean(partitionKeyBuilder, colValue);
                    }
                    else if (pgOid.IsArrayOfText())
                    {
                        JsonUtils.WriteArrayOfText(JsonBuilder, colValue);
                        if (keyColBuilder != null) JsonUtils.WriteArrayOfText(keyColBuilder, colValue);
                        if (partitionKeyBuilder != null) JsonUtils.WriteArrayOfText(partitionKeyBuilder, colValue);
                    }
                    else
                    {
                        JsonUtils.WriteText(JsonBuilder, colValue);
                        if (keyColBuilder != null) JsonUtils.WriteText(keyColBuilder, colValue);
                        if (partitionKeyBuilder != null) JsonUtils.WriteText(partitionKeyBuilder, colValue);
                    }
                }
            }

            if (KeyColValueBuilder.Length > 0)
            {
                KeyColValueBuilder.Append(']');
            }

            if (PartitionColValueBuilder.Length > 0)
            {
                PartitionColValueBuilder.Append("]");
            }
        }

        private static bool IsIncluded(IReadOnlyList<string>? includedCols, RelationMessage.Column col)
        {
            if (includedCols == null) return true; // if not specified, included by default

            foreach (var c in includedCols)
            {
                if (c == col.ColumnName)
                {
                    return true;
                }
            }

            return false;
        }

        private static bool IsPartitionKeyCol(IReadOnlyList<string>? partitionKeyFields, RelationMessage.Column col)
        {
            if (partitionKeyFields == null) return false;

            foreach (var c in partitionKeyFields)
            {
                if (c == col.ColumnName)
                {
                    return true;
                }
            }

            return false;
        }

        private void WriteSchema(RelationMessage relation, string tableName, IReadOnlyList<string>? includedCols)
        {
            JsonBuilder.Append("\"schema\":{");

            JsonBuilder.Append("\"tableName\":");
            JsonBuilder.Append('"');
            JsonUtils.EscapeText(JsonBuilder, tableName);
            JsonBuilder.Append('"');

            JsonBuilder.Append(",\"columns\":[");

            var i = 0;
            foreach (var col in relation.Columns)
            {
                if (!IsIncluded(includedCols, col)) continue;

                var isKeyColumn = (col.Flags & RelationMessage.Column.ColumnFlags.PartOfKey)
                    == RelationMessage.Column.ColumnFlags.PartOfKey;

                if (i > 0) JsonBuilder.Append(',');

                JsonBuilder.Append('{');

                JsonBuilder.Append("\"name\":");
                JsonBuilder.Append('"');
                JsonUtils.EscapeText(JsonBuilder, col.ColumnName);
                JsonBuilder.Append('"');

                JsonBuilder.Append(",\"isKey\":");
                JsonBuilder.Append(isKeyColumn ? "true" : "false");

                JsonBuilder.Append(",\"dataType\":");
                JsonUtils.EscapeText(JsonBuilder, col.DataTypeId.ToString());

                if (col.TypeModifier != -1)
                {
                    JsonBuilder.Append(",\"typeModifier\":");
                    JsonUtils.EscapeText(JsonBuilder, col.TypeModifier.ToString());
                }

                if (_typeNames.TryGetValue(col.DataTypeId, out var typeName))
                {
                    JsonBuilder.Append(",\"typeName\":\"");
                    JsonUtils.EscapeText(JsonBuilder, typeName);
                    JsonBuilder.Append('"');
                }

                JsonBuilder.Append('}');
                i++;
            }

            JsonBuilder.Append(']'); // columns
            JsonBuilder.Append('}'); // schema
        }

        private void WriteSchemaCompact(RelationMessage relation, string tableName, IReadOnlyList<string>? includedCols)
        {
            JsonBuilder.Append("\"s\":[");
            JsonBuilder.Append('"');
            JsonUtils.EscapeText(JsonBuilder, tableName);
            JsonBuilder.Append('"');

            foreach (var col in relation.Columns)
            {
                if (!IsIncluded(includedCols, col)) continue;

                JsonBuilder.Append(',');
                JsonBuilder.Append('[');

                var isKeyColumn = (col.Flags & RelationMessage.Column.ColumnFlags.PartOfKey)
                    == RelationMessage.Column.ColumnFlags.PartOfKey;

                JsonBuilder.Append('"');
                JsonUtils.EscapeText(JsonBuilder, col.ColumnName);
                JsonBuilder.Append('"');
                JsonBuilder.Append(',');

                JsonBuilder.Append(isKeyColumn ? '1' : '0');
                JsonBuilder.Append(',');

                JsonUtils.EscapeText(JsonBuilder, col.DataTypeId.ToString());

                // the type name comes after the type modifier, so then the modifier is there even when it is -1
                var hasTypeName = _typeNames.TryGetValue(col.DataTypeId, out var typeName);

                if (col.TypeModifier != -1 || hasTypeName)
                {
                    JsonBuilder.Append(',');
                    JsonUtils.EscapeText(JsonBuilder, col.TypeModifier.ToString());
                }

                if (hasTypeName)
                {
                    JsonBuilder.Append(",\"");
                    JsonUtils.EscapeText(JsonBuilder, typeName);
                    JsonBuilder.Append('"');
                }

                JsonBuilder.Append(']');
            }

            JsonBuilder.Append(']');
        }
    }
}
