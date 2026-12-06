using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using System;

namespace PgOutput2Json.RabbitMqStreams
{
    public class RabbitMqStreamsPublisherOptions
    {
        public string StreamName { get; set; } = "pgoutput2json";

        /// <summary>
        /// Default is false
        /// </summary>
        public bool WriteTableNameToMessageKey { get; set; }
        
        public bool IsSuperStream { get; set; }

        /// <summary>
        /// Number of the messages sent for each frame-send.<br/>
        /// High values can increase the throughput.<br/>
        /// Low values can reduce the messages latency.<br/>
        /// Default value is 100.
        /// </summary>
        public int MessageBufferSize { get; set; } = 100;

        /// <summary>
        /// The largest frame the server takes, its <c>stream.frame_max</c> (1,048,576 bytes by default). The messages of a
        /// single stream are sent in lists, and a list must fit in one frame: it is sent before it grows past this, and a
        /// message that does not fit alone fails the batch. Set it if the server has another frame_max.
        /// </summary>
        public int MaxFrameSize { get; set; } = 1_048_576;

        /// <summary>
        /// Skips the changes that PostgreSQL replays after a reconnect: the position ("w" and "n") of the last message in
        /// the stream is read when connecting. Only for a single stream that only the listener writes to, without the
        /// initial data copy (Build throws otherwise). Needs RabbitMQ 3.11 or later. Default is false.
        /// </summary>
        public bool UseDeduplication { get; set; }

        /// <summary>
        /// With <see cref="UseDeduplication"/>: how long to wait for the last message of the stream when connecting.
        /// Default is 30 seconds.
        /// </summary>
        public TimeSpan LastPositionTimeout { get; set; } = TimeSpan.FromSeconds(30);

        public StreamSystemConfig StreamSystemConfig { get; set; } = new StreamSystemConfig
        {
            UserName = "guest",
            Password = "guest",
            VirtualHost = "/",
            Endpoints = [],

            ClientProvidedName = "PgOutput2Json",
        };

        public SuperStreamConfig SuperStreamConfig { get; set; } = new SuperStreamConfig
        {
            Routing = msg =>
            {
                return msg.ApplicationProperties != null
                    && msg.ApplicationProperties.TryGetValue(ApplicationProperties.PartitionKey, out var partitionKey)
                    && partitionKey != null
                    ? partitionKey.ToString()
                    : msg.Properties?.MessageId?.ToString() ?? Guid.NewGuid().ToString();
            },
            RoutingStrategyType = RoutingStrategyType.Hash,
        };
    }
}
