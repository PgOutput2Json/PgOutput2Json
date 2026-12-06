using System;
using System.Globalization;

namespace PgOutput2Json
{
    /// <summary>
    /// The position an output saves with its data: the whole deduplication key ("e", "tl", "w", "n"), saved as
    /// "e/tl/w/n". A position of an earlier version is "w/n": epoch 0, with the timeline not known (0), which the
    /// listener compares by the position within the epoch (see <see cref="SourceLineage.IsAtOrBefore"/>).
    /// </summary>
    internal readonly record struct StorePosition(uint Epoch, uint Timeline, ulong TxFinalLsn, ulong MessageNo)
    {
        public static StorePosition Of(JsonMessage message) => new(message.Epoch, message.Timeline, message.TxFinalLsn, message.MessageNo);

        public static StorePosition Of(ChangeRow row) => new(row.Epoch, row.Timeline, row.TxFinalLsn, row.MessageNo);

        /// <summary>No position: nothing published, or only copied rows.</summary>
        public bool IsEmpty => TxFinalLsn == 0 && MessageNo == 0;

        public (uint Epoch, uint Timeline, ulong TxFinalLsn, ulong MessageNo) ToTuple() => (Epoch, Timeline, TxFinalLsn, MessageNo);

        public string Format() => string.Create(CultureInfo.InvariantCulture, $"{Epoch}/{Timeline}/{TxFinalLsn}/{MessageNo}");

        public override string ToString() => Format();

        /// <summary>"e/tl/w/n", or "w/n" of an earlier version.</summary>
        public static StorePosition Parse(string position)
        {
            var parts = position.Split('/');

            return parts.Length switch
            {
                2 => new StorePosition(0, 0, ParseULong(parts[0]), ParseULong(parts[1])),
                4 => new StorePosition(uint.Parse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture),
                                       uint.Parse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture),
                                       ParseULong(parts[2]),
                                       ParseULong(parts[3])),
                _ => throw new FormatException($"Not a position: {position}"),
            };
        }

        private static ulong ParseULong(string value) => ulong.Parse(value, NumberStyles.None, CultureInfo.InvariantCulture);
    }
}
