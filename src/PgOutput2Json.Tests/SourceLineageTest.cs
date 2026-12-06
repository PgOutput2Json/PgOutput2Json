using System;
using System.Text;

using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace PgOutput2Json.Tests
{
    [TestClass]
    public class SourceLineageTest
    {
        // the history file of timeline 3, as PostgreSQL writes it (blank lines between the entries)
        private const string HistoryOfTimeline3 = "1\t0/3000060\tno recovery target specified\n\n2\t0/50000A0\tno recovery target specified\n";

        [TestMethod]
        public void ParseHistory_should_read_every_ancestor_with_its_switch_point()
        {
            var ancestors = SourceLineage.ParseHistory(Encoding.UTF8.GetBytes(HistoryOfTimeline3));

            CollectionAssert.AreEqual(new[]
            {
                new SourceLineage.Ancestor(1, 0x3000060),
                new SourceLineage.Ancestor(2, 0x50000A0),
            }, ancestors);
        }

        [TestMethod]
        public void ParseHistory_should_skip_comments_and_blank_lines()
        {
            var ancestors = SourceLineage.ParseHistory(Encoding.UTF8.GetBytes("# a comment\r\n\r\n1\t1/0\tbefore the switch\r\n"));

            CollectionAssert.AreEqual(new[] { new SourceLineage.Ancestor(1, 0x1_0000_0000) }, ancestors);
        }

        [TestMethod]
        public void ParseHistory_should_reject_a_line_it_does_not_understand()
        {
            Assert.ThrowsExactly<FormatException>(() => SourceLineage.ParseHistory(Encoding.UTF8.GetBytes("1 not-an-lsn\n")));
        }

        /// <summary>
        /// A change before a switch point is on the old timeline, also when it is decoded again after the failover,
        /// so it keeps its key. A record at the switch point is the first one of the new timeline.
        /// </summary>
        [TestMethod]
        [DataRow(0x0UL, 1U)]
        [DataRow(0x300005FUL, 1U)]
        [DataRow(0x3000060UL, 2U)]
        [DataRow(0x500009FUL, 2U)]
        [DataRow(0x50000A0UL, 3U)]
        [DataRow(ulong.MaxValue, 3U)]
        public void GetTimeline_should_be_the_timeline_the_lsn_falls_on(ulong lsn, uint expected)
        {
            var lineage = new SourceLineage(0, 3, SourceLineage.ParseHistory(Encoding.UTF8.GetBytes(HistoryOfTimeline3)));

            Assert.AreEqual(expected, lineage.GetTimeline(lsn));
        }

        [TestMethod]
        public void GetTimeline_should_be_the_current_timeline_without_history()
        {
            Assert.AreEqual(1U, new SourceLineage(0, 1, []).GetTimeline(0x1234));
        }

        [TestMethod]
        // the same epoch and timeline: the position decides
        [DataRow(0U, 2U, 100UL, 2UL, true)]
        [DataRow(0U, 2U, 100UL, 3UL, true)]
        [DataRow(0U, 2U, 100UL, 4UL, false)]
        [DataRow(0U, 2U, 99UL, 9UL, true)]
        [DataRow(0U, 2U, 101UL, 1UL, false)]
        // an older timeline is the history before the switch: stored
        [DataRow(0U, 1U, 200UL, 1UL, true)]
        // a newer timeline: not stored, even at a lower LSN (the new primary reused it)
        [DataRow(0U, 3U, 50UL, 1UL, false)]
        // a newer epoch: another cluster, whatever its position
        [DataRow(1U, 1U, 1UL, 1UL, false)]
        public void IsAtOrBefore_should_compare_epoch_timeline_then_position(uint epoch, uint timeline, ulong lsn, ulong messageNo, bool expected)
        {
            var position = (Epoch: 0U, Timeline: 2U, TxFinalLsn: 100UL, MessageNo: 3UL);

            Assert.AreEqual(expected, SourceLineage.IsAtOrBefore(epoch, timeline, lsn, messageNo, position));
        }

        /// <summary>
        /// A publisher that keeps only "w" and "n" returns timeline 0: its position is compared within the epoch, as before.
        /// </summary>
        [TestMethod]
        [DataRow(1U, 100UL, 3UL, true)]
        [DataRow(2U, 100UL, 3UL, true)]
        [DataRow(2U, 100UL, 4UL, false)]
        public void IsAtOrBefore_should_compare_only_the_position_when_the_timeline_is_not_known(uint timeline, ulong lsn, ulong messageNo, bool expected)
        {
            Assert.AreEqual(expected, SourceLineage.IsAtOrBefore(0, timeline, lsn, messageNo, (0, 0, 100, 3)));
        }

        [TestMethod]
        public void EnsureNotBehind_should_throw_for_a_position_of_a_later_epoch()
        {
            var lineage = new SourceLineage(0, 1, []);

            var ex = Assert.ThrowsExactly<InvalidOperationException>(() => lineage.EnsureNotBehind((1, 1, 1, 1)));

            StringAssert.Contains(ex.Message, "epoch 1");
        }

        [TestMethod]
        public void EnsureNotBehind_should_throw_for_a_position_of_a_later_timeline()
        {
            var lineage = new SourceLineage(2, 1, []);

            var ex = Assert.ThrowsExactly<InvalidOperationException>(() => lineage.EnsureNotBehind((2, 3, 1, 1)));

            StringAssert.Contains(ex.Message, "timeline 3");
        }

        [TestMethod]
        [DataRow(0U, 0U)]
        [DataRow(1U, 0U)]
        [DataRow(1U, 5U)]
        [DataRow(2U, 2U)]
        public void EnsureNotBehind_should_accept_a_position_of_this_or_an_earlier_lineage(uint epoch, uint timeline)
        {
            new SourceLineage(2, 2, []).EnsureNotBehind((epoch, timeline, 100, 1));
        }
    }
}
