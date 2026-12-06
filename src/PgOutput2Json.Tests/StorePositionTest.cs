using System;

using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace PgOutput2Json.Tests
{
    /// <summary>
    /// The position the stores save with their data: the whole deduplication key, or "w/n" of an earlier version.
    /// </summary>
    [TestClass]
    public class StorePositionTest
    {
        [TestMethod]
        public void Format_should_write_epoch_timeline_lsn_and_message_number()
        {
            Assert.AreEqual("2/3/18446744073709551615/7", new StorePosition(2, 3, ulong.MaxValue, 7).Format());
        }

        [TestMethod]
        [DataRow("2/3/300/7", 2U, 3U, 300UL, 7UL)]
        [DataRow("4294967295/4294967295/18446744073709551615/18446744073709551615", uint.MaxValue, uint.MaxValue, ulong.MaxValue, ulong.MaxValue)]
        // an earlier version: epoch 0, the timeline not known
        [DataRow("300/7", 0U, 0U, 300UL, 7UL)]
        public void Parse_should_read_the_whole_key_or_the_position_of_an_earlier_version(string text, uint epoch, uint timeline, ulong lsn, ulong messageNo)
        {
            Assert.AreEqual(new StorePosition(epoch, timeline, lsn, messageNo), StorePosition.Parse(text));
        }

        [TestMethod]
        [DataRow("300")]
        [DataRow("1/2/3")]
        [DataRow("1/2/3/4/5")]
        [DataRow("-1/7")]
        [DataRow("1/2/x/4")]
        public void Parse_should_reject_anything_else(string text)
        {
            Assert.ThrowsExactly<FormatException>(() => StorePosition.Parse(text));
        }
    }
}
