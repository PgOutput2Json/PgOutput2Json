using System;
using System.Collections.Generic;

using Npgsql;

namespace PgOutput2Json
{
    public sealed class ReplicationListenerOptions
    {
        public NpgsqlDataSourceBuilder DataSourceBuilder { get; private set; } = new NpgsqlDataSourceBuilder();

        public string ConnectionString => DataSourceBuilder.ConnectionString;

        public string[] PublicationNames { get; internal set; } = [];
        public string ReplicationSlotName { get; internal set; } = string.Empty;

        public bool UseTemporarySlot { get; internal set; } = true;

        public int BatchSize { get; internal set; } = 100;

        /// <summary>
        /// When sending in batches the the sending of a message is delayed for the time specified here (100ms by default, minimum 10ms). 
        /// This allows more messages to join the batch. 
        /// If no new messages are received in the specified time, or the batch is full, the batch is sent. 
        ///
        /// This means that batching increases latency, but improves the overall throughput.
        /// </summary>
        public TimeSpan BatchWaitTime { get; internal set; } = TimeSpan.FromMilliseconds(100);

        /// <summary>
        /// This is used to extract partition key values needed for some publishers (Kafka, RabbitMq).
        /// It is an optimization feature - to avoid parsing json during publishing.
        /// </summary>
        public Dictionary<string, IReadOnlyList<string>> PartitionKeyColumns { get; internal set; } = [];

        public Dictionary<string, IReadOnlyList<string>> IncludedColumns { get; internal set; } = [];

        /// <summary>
        /// Copy the existing rows of the published tables to the publisher. Default is false.
        /// Each table is copied once per replication slot, from a snapshot, while the other tables are streamed;
        /// the table's own changes are published after its copy. The progress is kept in the source database.
        /// </summary>
        public bool CopyData { get; internal set; }

        /// <summary>
        /// The number of tables synced at the same time. Each one uses a replication slot and two connections.
        /// </summary>
        public int MaxParallelCopyJobs { get; internal set; } = 2;

        /// <summary>
        /// The number of workers that copy one table, each with a connection of its own, in chunks of 1000 pages
        /// from the same snapshot. Default is 1. An output that cannot take parallel writes uses one.
        /// </summary>
        public int CopyWorkersPerTable { get; internal set; } = 1;

        /// <summary>
        /// Interval at which pg_logical_emit_message is called to prevent restart_lsn from lagging
        /// when replicated tables are idle but other tables generate WAL.
        /// Set to <see cref="TimeSpan.Zero"/> or <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> to disable.
        /// Default is 10 seconds.
        /// </summary>
        public TimeSpan IdleWalMessageInterval { get; internal set; } = TimeSpan.FromSeconds(10);

        /// <summary>
        /// How long the listener waits after an error before it connects again and publishes the unconfirmed
        /// changes again. A failed initial sync of a table waits the same time before it is tried again.
        /// Default is 10 seconds.
        /// </summary>
        public TimeSpan ReconnectDelay { get; internal set; } = TimeSpan.FromSeconds(10);

        /// <summary>
        /// Skips the transactions that have a replication origin: the changes that came to the source by replication,
        /// such as those a subscription applies (pgoutput sends an Origin message after their Begin). The same as the
        /// origin = none option of PostgreSQL's own subscriptions, but filtered by the listener: the server still sends
        /// those changes. Default is false.
        /// </summary>
        public bool SkipReplicatedChanges { get; internal set; }

        /// <summary>
        /// Confirms a batch to the publisher only between transactions, so that every batch has whole transactions:
        /// a batch that reaches <see cref="BatchSize"/> in a transaction waits for its commit, and so does the confirm
        /// after <see cref="BatchWaitTime"/>. A batch is then as large as its largest transaction needs. The messages of a
        /// transaction have the same "w". Default is false: a batch is confirmed when it is full, also in a transaction.
        /// </summary>
        public bool ConfirmOnTransactionBoundary { get; internal set; }
    }
}
