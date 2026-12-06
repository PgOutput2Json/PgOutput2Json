using System;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PgOutput2Json
{
    public class PgOutput2JsonBuilder
    {
        private IMessagePublisherFactory? _messagePublisherFactory;
        private ILoggerFactory? _loggerFactory;

        private readonly JsonOptions _jsonOptions = new();

        internal JsonOptions JsonOptions => _jsonOptions;
        private readonly ReplicationListenerOptions _listenerOptions = new();

        public static PgOutput2JsonBuilder Create()
        {
            return new PgOutput2JsonBuilder();
        }

        public PgOutput2JsonBuilder WithPgConnectionString(string connectionString)
        {
            _listenerOptions.DataSourceBuilder.ConnectionStringBuilder.ConnectionString = connectionString;
            return this;
        }

        public PgOutput2JsonBuilder WithPgDataSource(Action<NpgsqlDataSourceBuilder> builderAction)
        {
            builderAction(_listenerOptions.DataSourceBuilder);
            return this;
        }

        public PgOutput2JsonBuilder WithPgReplicationSlot(string replicationSlotName, bool useTemporarySlot = false)
        {
            _listenerOptions.ReplicationSlotName = replicationSlotName;
            _listenerOptions.UseTemporarySlot = useTemporarySlot;
            return this;
        }

        public PgOutput2JsonBuilder WithPgPublications(params string[] publicationNames)
        {
            _listenerOptions.PublicationNames = publicationNames;
            return this;
        }

        /// <param name="columnNames"></param>
        /// <returns></returns>
        public PgOutput2JsonBuilder WithPartitionKeyFields(string tableName, string field, params string[] additionalFields)
        {
            _listenerOptions.PartitionKeyColumns[tableName] = [ field, .. additionalFields];
            return this;
        }

        /// <summary>
        /// Specifies which table columns to include in the JSON output. 
        /// If a table is not specified at all, then all columns are included in the output.
        /// </summary>
        /// <param name="tableName"></param>
        /// <param name="columnNames"></param>
        /// <returns></returns>
        public PgOutput2JsonBuilder WithPgColumns(string tableName, params string[] columnNames)
        {
            _listenerOptions.IncludedColumns[tableName] = columnNames;
            return this;
        }

        /// <summary>
        /// The factory an output registered, so that the benchmark can wrap it.
        /// </summary>
        internal IMessagePublisherFactory? MessagePublisherFactory => _messagePublisherFactory;

        public PgOutput2JsonBuilder WithMessagePublisherFactory(IMessagePublisherFactory messagePublisherFactory)
        {
            _messagePublisherFactory = messagePublisherFactory;
            return this;
        }

        public PgOutput2JsonBuilder WithMessageHandler(SimpleMessageHandler messageHandler)
        {
            _messagePublisherFactory = new SimpleMessagePublisherFactory(messageHandler);
            return this;
        }

        public PgOutput2JsonBuilder WithBatchSize(int batchSize)
        {
            _listenerOptions.BatchSize = batchSize;
            return this;
        }

        public PgOutput2JsonBuilder WithLoggerFactory(ILoggerFactory loggerFactory)
        {
            _listenerOptions.DataSourceBuilder.UseLoggerFactory(loggerFactory);
            _loggerFactory = loggerFactory;
            return this;
        }

        public PgOutput2JsonBuilder WithJsonOptions(Action<JsonOptions> configureAction)
        {
            configureAction.Invoke(_jsonOptions);
            return this;
        }

        /// <summary>
        /// Copies the existing rows of the published tables, each table once per replication slot.
        /// </summary>
        /// <param name="copyData">Turns the copy on or off.</param>
        /// <param name="maxParallelJobs">The number of tables synced at the same time. Each one uses a replication slot and two connections.</param>
        public PgOutput2JsonBuilder WithInitialDataCopy(bool copyData = false, int maxParallelJobs = 2)
        {
            return WithInitialDataCopy(copyData, maxParallelJobs, 1);
        }

        /// <summary>
        /// Copies the existing rows of the published tables, each table once per replication slot.
        /// </summary>
        /// <param name="copyData">Turns the copy on or off.</param>
        /// <param name="maxParallelJobs">The number of tables synced at the same time. Each one uses a replication slot and two connections.</param>
        /// <param name="workersPerTable">
        /// The number of workers that copy one table, in chunks of 1000 pages from the same snapshot. Each worker
        /// after the first uses one more connection and one more publisher. An output that cannot take parallel writes uses one.
        /// </param>
        public PgOutput2JsonBuilder WithInitialDataCopy(bool copyData, int maxParallelJobs, int workersPerTable)
        {
            _listenerOptions.CopyData = copyData;
            _listenerOptions.MaxParallelCopyJobs = maxParallelJobs;
            _listenerOptions.CopyWorkersPerTable = workersPerTable;
            return this;
        }

        public PgOutput2JsonBuilder WithIdleWalMessageInterval(TimeSpan interval)
        {
            _listenerOptions.IdleWalMessageInterval = interval;
            return this;
        }

        /// <summary>
        /// How long the listener waits after an error (the output is down, the slot is in use, PostgreSQL is
        /// not reachable) before it connects again. Default is 10 seconds.
        /// </summary>
        public PgOutput2JsonBuilder WithReconnectDelay(TimeSpan delay)
        {
            _listenerOptions.ReconnectDelay = delay;
            return this;
        }

        /// <summary>
        /// Skips the changes that came to the source by replication (transactions with a replication origin, such as
        /// those a subscription applies), like the origin = none option of PostgreSQL's own subscriptions. Off by default.
        /// With it, the slot on the new cluster of a blue/green switch can be created before the switch: the changes that
        /// come to it from the old cluster, which the listener publishes from there, are not published twice.
        /// </summary>
        public PgOutput2JsonBuilder WithSkipReplicatedChanges(bool skip = true)
        {
            _listenerOptions.SkipReplicatedChanges = skip;
            return this;
        }

        /// <summary>
        /// Confirms the batches to the output only between transactions, so that the output has every change of a
        /// transaction when it confirms (flushes) a batch, and the messages of a transaction share their "w". Off by
        /// default: a batch is confirmed when it is full, also in the middle of a transaction. With it, a batch is as large
        /// as its largest transaction needs, and the batch size is a minimum. A transaction that touches a table that is
        /// still being synced is published in two parts, by the main stream and by the table's sync worker.
        /// </summary>
        public PgOutput2JsonBuilder WithConfirmOnTransactionBoundary(bool confirm = true)
        {
            _listenerOptions.ConfirmOnTransactionBoundary = confirm;
            return this;
        }

        public IPgOutput2Json Build()
        {
            if (_listenerOptions.DataSourceBuilder.ConnectionString == string.Empty)
            {
                throw new InvalidOperationException("PostgreSQL data source must be configured");
            }

            if (_listenerOptions.PublicationNames == null || _listenerOptions.PublicationNames.Length == 0)
            {
                throw new InvalidOperationException("At least one PostgreSQL publication name must be provided");
            }

            if (_messagePublisherFactory == null)
            {
                throw new InvalidOperationException("MessagePublisherFactory must be provided");
            }

            // an output that reads the rows itself (the stores) needs its write mode, wherever WithJsonOptions was called
            if (_messagePublisherFactory.RequiredWriteMode is { } requiredWriteMode)
            {
                _jsonOptions.WriteMode = requiredWriteMode;
            }

            if (_listenerOptions.BatchSize <= 0)
            {
                throw new InvalidOperationException("Batch size must be greater than zero");
            }

            // if not explicitely specified in builder, use temporary slot only if slot name is not provided

            if (!_listenerOptions.UseTemporarySlot && string.IsNullOrWhiteSpace(_listenerOptions.ReplicationSlotName))
            {
                throw new InvalidOperationException("Replication slot name must be provided for permanent slots");
            }

            _listenerOptions.DataSourceBuilder.ConnectionStringBuilder.Timezone ??= "UTC";

            if (_listenerOptions.MaxParallelCopyJobs <= 0)
            {
                _listenerOptions.MaxParallelCopyJobs = 1;
            }

            if (_listenerOptions.CopyWorkersPerTable <= 0)
            {
                _listenerOptions.CopyWorkersPerTable = 1;
            }

            if (_listenerOptions.ReconnectDelay < TimeSpan.Zero)
            {
                throw new InvalidOperationException("Reconnect delay must not be negative");
            }

            if (_listenerOptions.BatchWaitTime < TimeSpan.FromMilliseconds(10))
            {
                _listenerOptions.BatchWaitTime = TimeSpan.FromMilliseconds(10);
            }

            _messagePublisherFactory.Validate(_listenerOptions);

            var listener = new ReplicationListener(_messagePublisherFactory, _listenerOptions, _jsonOptions, _loggerFactory);

            var pgOutput2Json = new PgOutput2Json(listener, _loggerFactory);

            return pgOutput2Json;
        }

    }
}
