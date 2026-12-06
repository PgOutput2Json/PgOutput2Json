using System;

namespace PgOutput2Json.ClickHouse
{
    /// <summary>
    /// The _version of a row: the whole deduplication key in a UInt128, so that the order of the numbers is the order of
    /// the keys (epoch, timeline, LSN, message number): 8 bits of the epoch, 16 of the timeline, 64 of the LSN and 40 of
    /// the message number. A value that does not fit fails the batch: it would put the change before older ones.
    /// </summary>
    internal static class ClickHouseVersion
    {
        public const int EpochBits = 8;
        public const int TimelineBits = 16;
        public const int MessageNoBits = 40;

        public static UInt128 Of(JsonMessage message) => Of(message.Epoch, message.Timeline, message.TxFinalLsn, message.MessageNo);

        public static UInt128 Of(ChangeRow row) => Of(row.Epoch, row.Timeline, row.TxFinalLsn, row.MessageNo);

        public static UInt128 Of(uint epoch, uint timeline, ulong txFinalLsn, ulong messageNo)
        {
            if (epoch >= 1U << EpochBits)
            {
                throw new InvalidOperationException($"The epoch of the source, {epoch}, does not fit in the {EpochBits} bits it has in the ClickHouse _version (at most {(1U << EpochBits) - 1})");
            }

            if (timeline >= 1U << TimelineBits)
            {
                throw new InvalidOperationException($"The timeline of the source, {timeline}, does not fit in the {TimelineBits} bits it has in the ClickHouse _version (at most {(1U << TimelineBits) - 1})");
            }

            if (messageNo >= 1UL << MessageNoBits)
            {
                throw new InvalidOperationException($"The message number {messageNo} of the transaction at {txFinalLsn} does not fit in the {MessageNoBits} bits it has in the ClickHouse _version");
            }

            return (UInt128)epoch << (TimelineBits + 64 + MessageNoBits)
                 | (UInt128)timeline << (64 + MessageNoBits)
                 | (UInt128)txFinalLsn << MessageNoBits
                 | messageNo;
        }
    }
}
