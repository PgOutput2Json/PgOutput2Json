using System.Text;

using Microsoft.VisualStudio.TestTools.UnitTesting;

using RabbitMQ.Stream.Client;

using PgOutput2Json.RabbitMqStreams;

namespace PgOutput2Json.Tests
{
    /// <summary>
    /// The publisher cuts the lists of messages by its own upper bound of what a message takes in a frame, not by
    /// Message.Size (which allocates). The client refuses a list whose Message.Size add up to more than the frame, so the
    /// bound may never be below it, also at the lengths where AMQP switches to a longer encoding (255 and 256 bytes).
    /// </summary>
    [TestClass]
    public class RabbitMqStreamsFrameBytesTest
    {
        [TestMethod]
        [DataRow(0, 0, -1)]
        [DataRow(10, 3, -1)]
        [DataRow(255, 255, 255)]
        [DataRow(256, 256, 256)]
        [DataRow(100_000, 1_000, 1_000)]
        [DataRow(1, 0, 0)]
        public void Frame_bytes_should_be_at_least_the_size_the_client_counts(int bodyLength, int messageIdLength, int partitionKeyLength)
        {
            var body = Encoding.UTF8.GetBytes(new string('x', bodyLength));
            var messageId = new string('é', messageIdLength);
            var partitionKey = partitionKeyLength < 0 ? null : new string('k', partitionKeyLength);

            var message = new Message(body)
            {
                Properties = new RabbitMQ.Stream.Client.AMQP.Properties { MessageId = messageId },
            };

            if (partitionKey != null)
            {
                message.ApplicationProperties = new RabbitMQ.Stream.Client.AMQP.ApplicationProperties { { ApplicationProperties.PartitionKey, partitionKey } };
            }

            var frameBytes = RabbitMqStreamsPublisher.FrameBytes(body, messageId, partitionKey);

            Assert.IsTrue(frameBytes >= message.Size + RabbitMqStreamsPublisher.FrameBytesPerMessage, $"{frameBytes} < {message.Size} + {RabbitMqStreamsPublisher.FrameBytesPerMessage}");

            // and not much more: the lists stay close to a frame
            Assert.IsTrue(frameBytes <= message.Size + RabbitMqStreamsPublisher.FrameBytesPerMessage + RabbitMqStreamsPublisher.AmqpBytesPerMessage, $"{frameBytes} vs {message.Size}");
        }
    }
}
