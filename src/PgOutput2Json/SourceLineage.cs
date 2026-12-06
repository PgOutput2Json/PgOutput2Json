using System;
using System.Collections.Generic;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Npgsql.Replication;
using NpgsqlTypes;

namespace PgOutput2Json
{
    /// <summary>
    /// The history of the source a change comes from, which the deduplication key ("e", "tl", "w", "n") needs:
    /// LSNs order the changes of one timeline only.
    ///
    /// A promoted standby starts a new timeline at a switch point, and can write changes at the LSNs the old
    /// primary used after it. The timeline of a change is the one its LSN falls on in the timeline history
    /// (not the timeline of the connection), so a change before a switch point that is decoded again after a
    /// failover keeps its key.
    ///
    /// The epoch orders unrelated sources: a different cluster (another system identifier, e.g. the green
    /// cluster of a blue/green switch, filled by logical replication) has LSNs and timelines that have nothing
    /// to do with those of the old one. It is kept in the source database with the system identifier, and goes
    /// up by one when the listener finds another one (see <see cref="TableSyncState"/>).
    /// </summary>
    internal sealed class SourceLineage
    {
        /// <summary>A timeline that ended at a switch point: its changes are before it.</summary>
        internal readonly record struct Ancestor(uint Timeline, ulong SwitchPoint);

        private readonly Ancestor[] _ancestors;

        public SourceLineage(uint epoch, uint timeline, IReadOnlyList<Ancestor> ancestors)
        {
            Epoch = epoch;
            Timeline = timeline;

            _ancestors = [.. ancestors];

            Array.Sort(_ancestors, (a, b) => a.SwitchPoint.CompareTo(b.SwitchPoint));
        }

        public uint Epoch { get; }

        /// <summary>The timeline of the source when the listener connected.</summary>
        public uint Timeline { get; }

        /// <summary>
        /// The timeline of the WAL at an LSN: the first ancestor that ended after it, or the current timeline.
        /// A record at a switch point is on the new timeline.
        /// </summary>
        public uint GetTimeline(ulong lsn)
        {
            foreach (var ancestor in _ancestors)
            {
                if (lsn < ancestor.SwitchPoint) return ancestor.Timeline;
            }

            return Timeline;
        }

        /// <summary>
        /// The system identifier, the timeline and its history (timeline 1 has none) of the server of a replication connection.
        /// </summary>
        public static async Task<(string SystemId, uint Timeline, List<Ancestor> Ancestors)> ReadAsync(ReplicationConnection connection, CancellationToken token)
        {
            var system = await connection.IdentifySystem(token).ConfigureAwait(false);

            var ancestors = system.Timeline > 1
                ? ParseHistory(await ReadHistoryAsync(connection, system.Timeline, token).ConfigureAwait(false))
                : [];

            return (system.SystemId, system.Timeline, ancestors);
        }

        /// <summary>
        /// The content of the history file of a timeline. Npgsql before 11 casts it to byte[], but PostgreSQL sends it
        /// as text (since 14, which is the oldest version the library supports), so its TimelineHistory always throws
        /// after it has read the whole reply. Then the command is sent again through the private method TimelineHistory
        /// uses, which returns the text. Npgsql 11 (net10.0 and later only) reads the raw bytes, and needs nothing of this.
        /// </summary>
        private static async Task<byte[]> ReadHistoryAsync(ReplicationConnection connection, uint timeline, CancellationToken token)
        {
            try
            {
                return (await connection.TimelineHistory(timeline, token).ConfigureAwait(false)).Content;
            }
            catch (InvalidCastException)
            {
                var readSingleRow = typeof(ReplicationConnection).GetMethod("ReadSingleRow", BindingFlags.Instance | BindingFlags.NonPublic)
                    ?? throw new NotSupportedException("This version of Npgsql cannot read the timeline history");

                var parameters = readSingleRow.GetParameters();
                var arguments = new object?[parameters.Length];

                arguments[0] = $"TIMELINE_HISTORY {timeline.ToString(CultureInfo.InvariantCulture)}";
                arguments[1] = token;

                for (var i = 2; i < parameters.Length; i++) arguments[i] = parameters[i].DefaultValue;

                var row = await ((Task<object[]>)readSingleRow.Invoke(connection, arguments)!).ConfigureAwait(false);

                return row[1] switch
                {
                    byte[] bytes => bytes,
                    string text => Encoding.UTF8.GetBytes(text),
                    _ => throw new NotSupportedException("This version of Npgsql cannot read the timeline history"),
                };
            }
        }

        /// <summary>
        /// True if a change is at or before the position a publisher returned (the change was stored), comparing the
        /// epoch, the timeline and the position in this order. A position with timeline 0 (not known) is compared
        /// by its position within the epoch.
        /// </summary>
        public static bool IsAtOrBefore(uint epoch, uint timeline, ulong txFinalLsn, ulong messageNo,
                                        (uint Epoch, uint Timeline, ulong TxFinalLsn, ulong MessageNo) position)
        {
            if (epoch != position.Epoch) return epoch < position.Epoch;

            if (position.Timeline != 0 && timeline != position.Timeline) return timeline < position.Timeline;

            return (txFinalLsn, messageNo).CompareTo((position.TxFinalLsn, position.MessageNo)) <= 0;
        }

        /// <summary>
        /// Throws if a publisher's position is ahead of the source: it is from a later epoch, or from a later timeline
        /// of this epoch. Then the source has lost its own history (its pgoutput2json tables were not carried over to
        /// another cluster, or it is behind the cluster the output was fed from), and every change would be skipped.
        /// </summary>
        public void EnsureNotBehind((uint Epoch, uint Timeline, ulong TxFinalLsn, ulong MessageNo) position)
        {
            if (position.Epoch > Epoch)
            {
                throw new InvalidOperationException($"The output's position is from epoch {position.Epoch}, but the source is at epoch {Epoch}. " +
                    $"The source has lost the epoch it keeps in schema {TableSyncState.Schema} (it was not replicated to this cluster?). " +
                    "Every change would be skipped as a duplicate, so the listener stops here.");
            }

            if (position.Epoch == Epoch && position.Timeline > Timeline)
            {
                throw new InvalidOperationException($"The output's position is from timeline {position.Timeline}, but the source is on timeline {Timeline}. " +
                    "The source is behind the server the output was fed from, and every change would be skipped as a duplicate, so the listener stops here.");
            }
        }

        /// <summary>
        /// A timeline history file: a line per ancestor, "timeline TAB switch point TAB reason", and comment lines starting with #.
        /// </summary>
        internal static List<Ancestor> ParseHistory(byte[] content)
        {
            var result = new List<Ancestor>();

            foreach (var rawLine in Encoding.UTF8.GetString(content).Split('\n'))
            {
                var line = rawLine.Trim();

                if (line.Length == 0 || line[0] == '#') continue;

                var parts = line.Split((char[]?)null, 3, StringSplitOptions.RemoveEmptyEntries);

                if (parts.Length < 2
                    || !uint.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var timeline)
                    || !NpgsqlLogSequenceNumber.TryParse(parts[1], out var switchPoint))
                {
                    throw new FormatException($"Unexpected line in the timeline history: {line}");
                }

                result.Add(new Ancestor(timeline, (ulong)switchPoint));
            }

            return result;
        }
    }
}
