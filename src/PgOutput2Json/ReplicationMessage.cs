using Npgsql.Replication.PgOutput.Messages;
using System;

namespace PgOutput2Json
{
    public class ReplicationMessage
    {
        public PgOutputReplicationMessage? Message { get; set; }
        public DateTime CommitTimeStamp { get; set; }
        public ulong TransactionFinalLsn { get; set; }
        public ulong MessageNo { get; set; }

        /// <summary>The epoch of the source, "e" in the JSON (see <see cref="JsonMessage.Epoch"/>).</summary>
        public uint Epoch { get; set; }

        /// <summary>The timeline of the transaction, "tl" in the JSON (see <see cref="JsonMessage.Timeline"/>).</summary>
        public uint Timeline { get; set; }
        public bool HasRelationChanged { get; set; }

        /// <summary>The joined name of the table of a row (schema.table, see <see cref="JsonMessage.TableName"/>), empty for other messages.</summary>
        public string TableName { get; set; } = "";
    }
}
