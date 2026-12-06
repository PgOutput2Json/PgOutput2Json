using System.Buffers;
using System.Text;

using Microsoft.VisualStudio.TestTools.UnitTesting;

using PgOutput2Json.RabbitMqStreams;

namespace PgOutput2Json.Tests
{
    /// <summary>
    /// The position that deduplication reads from the last message of a stream: the "e", "tl", "w" and "n" of a message
    /// of the listener, null for anything else.
    /// </summary>
    [TestClass]
    public class RabbitMqStreamsPositionTest
    {
        private static (uint, uint, ulong, ulong)? Read(string json) => RabbitMqStreamsPublisher.ReadPosition(new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(json)))?.ToTuple();

        [TestMethod]
        [DataRow("{\"c\":\"I\",\"w\":2485645760,\"n\":3,\"e\":2,\"tl\":4,\"t\":\"public.t\",\"r\":{\"id\":1}}", 2U, 4U, 2485645760UL, 3UL)]
        [DataRow("{\"c\":\"M\",\"w\":18446744073709551615,\"n\":1,\"e\":4294967295,\"tl\":1,\"p\":\"x\"}", uint.MaxValue, 1U, ulong.MaxValue, 1UL)]
        [DataRow("{\"c\":\"C\",\"w\":0,\"n\":0,\"e\":1,\"tl\":0,\"r\":{\"w\":5,\"e\":7}}", 1U, 0U, 0UL, 0UL)]
        public void Should_read_the_whole_key(string json, uint e, uint tl, ulong w, ulong n)
        {
            Assert.AreEqual((e, tl, w, n), Read(json));
        }

        /// <summary>
        /// A message of an earlier version has no "e" and "tl": epoch 0, with the timeline not known.
        /// </summary>
        [TestMethod]
        [DataRow("{\"c\":\"I\",\"w\":2485645760,\"n\":3,\"t\":\"public.t\",\"r\":{\"id\":1}}", 2485645760UL, 3UL)]
        [DataRow("{\"c\":\"C\",\"w\":0,\"n\":0,\"r\":{\"e\":5,\"tl\":6}}", 0UL, 0UL)]
        public void Should_read_w_and_n_of_an_earlier_version(string json, ulong w, ulong n)
        {
            Assert.AreEqual((0U, 0U, w, n), Read(json));
        }

        [TestMethod]
        [DataRow("{\"c\":\"I\",\"w\":-1,\"n\":1}")]
        [DataRow("{\"c\":\"I\",\"w\":1,\"n\":1.5}")]
        [DataRow("{\"c\":\"I\",\"w\":18446744073709551616,\"n\":1}")]
        [DataRow("{\"c\":\"I\",\"w\":\"1\",\"n\":1}")]
        [DataRow("{\"c\":\"I\",\"w\":1}")]
        [DataRow("{\"c\":\"I\",\"w\":1,\"n\":1,\"e\":-1,\"tl\":1}")]
        [DataRow("{\"c\":\"I\",\"w\":1,\"n\":1,\"e\":0,\"tl\":4294967296}")]
        [DataRow("{\"r\":{\"w\":1,\"n\":1}}")]
        [DataRow("[1,2]")]
        [DataRow("not json")]
        [DataRow("")]
        public void Should_be_null_for_another_message(string json)
        {
            Assert.IsNull(Read(json));
        }
    }
}
