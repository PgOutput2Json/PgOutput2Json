using Microsoft.Extensions.Logging;

namespace PgOutput2Json.MongoDb
{
    internal class MongoDbPublisherFactory : IMessagePublisherFactory
    {
        private readonly MongoDbPublisherOptions _options;

        // shared by the publishers: the main stream and the sync workers
        private readonly TargetNames _names;

        public MongoDbPublisherFactory(MongoDbPublisherOptions options)
        {
            _options = options;
            _names = new TargetNames(options.GetTableName);
        }

        // the compact write mode has the column types, and the JSON is not seen outside the output
        public JsonWriteMode? RequiredWriteMode => JsonWriteMode.Compact;

        public IMessagePublisher CreateMessagePublisher(ReplicationListenerOptions listenerOptions, string slotName, ILoggerFactory? loggerFactory)
        {
            return new MongoDbPublisher(_options, loggerFactory?.CreateLogger<MongoDbPublisher>())
            {
                Names = _names,
                MaxBufferedRows = listenerOptions.BatchSize,
            };
        }
    }
}
