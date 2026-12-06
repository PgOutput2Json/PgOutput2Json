using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

using StackExchange.Redis;

namespace PgOutput2Json.Redis
{
    public class RedisPublisher : MessagePublisher
    {
        public RedisPublisher(RedisPublisherOptions options, ILogger<RedisPublisher>? logger = null)
        {
            _options = options;
            _logger = logger;
        }

        /// <summary>
        /// The commands issued and not yet answered, besides the confirm: the batch size, set by the factory.
        /// </summary>
        internal int MaxPendingCommands { get; init; } = int.MaxValue;

        public override async Task PublishAsync(JsonMessage msg, CancellationToken token)
        {
            _redis ??= await ConnectAsync().ConfigureAwait(false);

            // Nothing may be sent after a command that failed: it would be in the stream before the replay of the
            // failed one, and a consumer that keeps a watermark would skip that replay. The client reconnects by
            // itself, so the publisher stops at the first failure; the listener replays the batch on a new connection.
            if (_connectionFailure is { } failure)
            {
                throw new InvalidOperationException("The connection to Redis failed while publishing the batch", failure);
            }

            // a batch larger than the batch size (a large transaction with ConfirmOnTransactionBoundary) waits for
            // the oldest command: the commands and their JSON are not held for the whole batch
            if (_publishedTasks.Count - _confirmedCount >= MaxPendingCommands)
            {
                var oldest = _publishedTasks[_confirmedCount++];

                await oldest.ConfigureAwait(false);
            }

            var json = msg.Json.ToString();
            var tableName = msg.TableName;
            var partition = GetPartitionId(msg, tableName);

            string name;

            if (_options.StreamNameSuffix == StreamNameSuffix.TableName)
            {
                name = string.Join(':', _options.StreamName, tableName);
            }
            else if (_options.StreamNameSuffix == StreamNameSuffix.TableNameAndPartition)
            {
                name = string.Join(':', _options.StreamName, tableName, partition);
            }
            else
            {
                name = _options.StreamName;
            }

            if (_options.PublishMode == PublishMode.Channel)
            {
                var task = _redis.GetSubscriber().PublishAsync(RedisChannel.Literal(name), json, CommandFlags.DemandMaster);

                _publishedTasks.Add(task);

                if (_logger != null && _logger.IsEnabled(LogLevel.Debug))
                {
                    _logger.LogDebug("Published to Channel={ChannelName}, Body={Body}", name, json);
                }
            }
            else
            {
                var task = _redis.GetDatabase().StreamAddAsync(name, "m", json, flags: CommandFlags.DemandMaster);

                _publishedTasks.Add(task);

                if (_logger != null && _logger.IsEnabled(LogLevel.Debug))
                {
                    _logger.LogDebug("Published to Stream={StreamName}, Body={Body}", name, json);
                }
            }
        }

        private int GetPartitionId(JsonMessage msg, string tableName)
        {
            if (!_options.TablePartitionCounts.TryGetValue(tableName, out var partitionCount) || partitionCount <= 0)
            {
                return 0;
            }

            var partitionKey = msg.PartitionKolValue.ToString();
            if (partitionKey == string.Empty)
            {
                partitionKey = msg.KeyKolValue.ToString();
            }

            // murmur2 - stable across restarts, unlike string.GetHashCode()
            return partitionKey != string.Empty ? (MurmurHash2.Hash(partitionKey) & 0x7fffffff) % partitionCount : 0;
        }

        public override async Task ConfirmAsync(CancellationToken token)
        {
            for (var i = _confirmedCount; i < _publishedTasks.Count; i++)
            {
                var task = _publishedTasks[i];

                await task.ConfigureAwait(false);
            }

            DisposeTasks();
        }

        private void DisposeTasks()
        {
            _publishedTasks.TryDispose(_logger);
            _publishedTasks.Clear();
            _confirmedCount = 0;
        }

        /// <summary>
        /// The user's configuration with the backlog policy FailFast: by default the client keeps the commands issued
        /// while it is disconnected and sends them when it is connected again, after the ones that failed with the
        /// connection. The connection is the publisher's own, and a failure of it stops the publisher.
        /// </summary>
        private async Task<ConnectionMultiplexer> ConnectAsync()
        {
            var configuration = _options.Redis.Clone();

            configuration.BacklogPolicy = BacklogPolicy.FailFast;

            var redis = await ConnectionMultiplexer.ConnectAsync(configuration).ConfigureAwait(false);

            redis.ConnectionFailed += (_, args) =>
            {
                // the commands go over the interactive connection, also PUBLISH; the one for subscriptions is not used
                if (args.ConnectionType != ConnectionType.Interactive) return;

                _connectionFailure ??= args.Exception ?? new InvalidOperationException($"The connection to {args.EndPoint} failed: {args.FailureType}");

                _logger?.LogWarning(args.Exception, "The connection to Redis failed ({FailureType}): the batch is published again on a new connection", args.FailureType);
            };

            return redis;
        }

        public override async ValueTask DisposeAsync()
        {
            DisposeTasks();

            await _redis.TryDisposeAsync(_logger)
                .ConfigureAwait(false);
        }

        private ConnectionMultiplexer? _redis;

        private List<Task> _publishedTasks = [];

        // the tasks at the start of _publishedTasks already awaited
        private int _confirmedCount;

        private volatile Exception? _connectionFailure;

        private readonly RedisPublisherOptions _options;
        private readonly ILogger<RedisPublisher>? _logger;
    }
}