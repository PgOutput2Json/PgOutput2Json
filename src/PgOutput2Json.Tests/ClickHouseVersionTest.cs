using System;

using Microsoft.VisualStudio.TestTools.UnitTesting;

using PgOutput2Json.ClickHouse;

namespace PgOutput2Json.Tests
{
    /// <summary>
    /// The ClickHouse _version: the whole deduplication key in a UInt128, ordered like the key.
    /// </summary>
    [TestClass]
    public class ClickHouseVersionTest
    {
        [TestMethod]
        public void Version_should_have_8_bits_of_epoch_16_of_timeline_64_of_lsn_and_40_of_message_number()
        {
            // in hex: 2 digits of the epoch, 4 of the timeline, 16 of the LSN, 10 of the message number
            Assert.AreEqual(UInt128.Parse("01" + "0003" + "0000000004000000" + "0000000005", System.Globalization.NumberStyles.HexNumber),
                ClickHouseVersion.Of(1, 3, 4UL << 24, 5));

            Assert.AreEqual(UInt128.MaxValue, ClickHouseVersion.Of(255, 65535, ulong.MaxValue, (1UL << 40) - 1));
            Assert.AreEqual(UInt128.Zero, ClickHouseVersion.Of(0, 0, 0, 0));
        }

        [TestMethod]
        // a later message of the same transaction
        [DataRow(1U, 2U, 100UL, 1UL, 1U, 2U, 100UL, 2UL)]
        // a later transaction
        [DataRow(1U, 2U, 100UL, 9UL, 1U, 2U, 101UL, 1UL)]
        // a later timeline at a lower LSN: the changes the old primary lost
        [DataRow(1U, 2U, ulong.MaxValue, (1UL << 40) - 1, 1U, 3U, 1UL, 1UL)]
        // a later epoch
        [DataRow(1U, 65535U, ulong.MaxValue, 9UL, 2U, 1U, 1UL, 1UL)]
        // a copied row is below every change of its epoch
        [DataRow(1U, 0U, 0UL, 0UL, 1U, 1U, 1UL, 1UL)]
        public void Version_should_be_ordered_like_the_key(uint e1, uint tl1, ulong w1, ulong n1, uint e2, uint tl2, ulong w2, ulong n2)
        {
            Assert.IsTrue(ClickHouseVersion.Of(e1, tl1, w1, n1) < ClickHouseVersion.Of(e2, tl2, w2, n2));
        }

        [TestMethod]
        [DataRow(256U, 1U, 1UL, "epoch")]
        [DataRow(1U, 65536U, 1UL, "timeline")]
        [DataRow(1U, 1U, 1UL << 40, "message number")]
        public void Value_that_does_not_fit_should_fail(uint epoch, uint timeline, ulong messageNo, string what)
        {
            var e = Assert.ThrowsExactly<InvalidOperationException>(() => ClickHouseVersion.Of(epoch, timeline, 100, messageNo));

            StringAssert.Contains(e.Message, what);
        }
    }
}
