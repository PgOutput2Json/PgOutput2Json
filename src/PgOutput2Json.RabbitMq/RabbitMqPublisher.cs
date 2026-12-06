using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace PgOutput2Json.RabbitMq
{
    public class RabbitMqPublisher: MessagePublisher
    {
        public RabbitMqPublisher(RabbitMqPublisherOptions options, int batchSize, ILogger<RabbitMqPublisher>? logger = null)
        {
            _options = options;
            _batchSize = batchSize;
            _logger = logger;
        }

        public override async Task PublishAsync(JsonMessage msg, CancellationToken token)
        {
            var channel = await EnsureConnectionAsync(token)
                .ConfigureAwait(false);

            // the rows of a batch are mostly of one table: its routing key is not made again for each of them
            if (msg.TableName != _tableName)
            {
                _tableName = msg.TableName;
                _routingKey = _tableName + ".0";
            }

            var tableName = _tableName;
            var partition = GetPartitionId(msg, tableName);

            var routingKey = partition == 0 ? _routingKey : string.Join('.', tableName, partition);

            if (_options.PersistencyConfigurationByTable.Count == 0 
                || !_options.PersistencyConfigurationByTable.TryGetValue(tableName, out var persistent))
            {
                persistent = _options.UsePersistentMessagesByDefault;
            }
            
            // the message of the log is made only when it is written: the body is the whole JSON
            if (_logger != null && _logger.IsEnabled(LogLevel.Debug))
            {
                _logger.SafeLogDebug("Publishing to Exchange={Exchange}, RoutingKey={RoutingKey}, Body={Body}", _options.ExchangeName, routingKey, msg.Json.ToString());
            }

            // the body is the client's until the message is sent, so it is an array of its own, made without a string of the JSON
            var body = Utf8Buffer.ToArray(msg.Json);

            var basicProperties = new BasicProperties { Type = tableName, Persistent = persistent };

            // A batch larger than the batch size (a large transaction with ConfirmOnTransactionBoundary) waits for the
            // broker to confirm the oldest message: the messages are not held for the whole batch, and they are sent one
            // after the other. The client's own limiter would delay a message instead, and a later one could pass it.
            if (_pendingTasks.Count - _confirmedCount >= _batchSize)
            {
                var oldest = _pendingTasks[_confirmedCount++];

                await oldest.ConfigureAwait(false);
            }

            var task = channel.BasicPublishAsync(_options.ExchangeName, routingKey, false, basicProperties, body, token);

            _pendingTasks.Add(task);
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
            for (var i = _confirmedCount; i < _pendingTasks.Count; i++)
            {
                var task = _pendingTasks[i];

                await task.ConfigureAwait(false);
            }

            _pendingTasks.Clear();
            _confirmedCount = 0;
        }

        public override async ValueTask DisposeAsync()
        {
            _pendingTasks.Clear();
            _confirmedCount = 0;

            await _channel.TryDisposeAsync(_logger)
                .ConfigureAwait(false);

            if (_connection != null)
            {
                try
                {
                    await _connection.CloseAsync()
                        .ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.SafeLogError(ex, "Error closing RabbitMq connection");
                }
            }

            await _connection.TryDisposeAsync(_logger)
                .ConfigureAwait(false);
        }

        private async ValueTask<IChannel> EnsureConnectionAsync(CancellationToken token)
        {
            if (_channel != null) return _channel;

            _logger.SafeLogInfo("Connecting to RabbitMQ");

            _connection = await _options.ConnectionFactory.CreateConnectionAsync(_options.HostNames, token)
                .ConfigureAwait(false);

            _connection.CallbackExceptionAsync += ConnectionOnCallbackExceptionAsync;
            _connection.ConnectionBlockedAsync += ConnectionOnConnectionBlockedAsync;
            _connection.ConnectionUnblockedAsync += ConnectionOnConnectionUnblockedAsync;
            _connection.ConnectionShutdownAsync += ConnectionOnConnectionShutdownAsync;

            _logger.SafeLogInfo("Connected to RabbitMQ");

            // No rate limiter: the client's ThrottlingRateLimiter counts the messages not sent yet (not the unconfirmed
            // ones, as its name says) and delays a message once it has half of them, so a later message, delayed less,
            // could be sent first. PublishAsync limits the unconfirmed messages itself.
            _channel = await _connection.CreateChannelAsync(new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true
            ), token)
                .ConfigureAwait(false);

            return _channel;
        }

        private Task ConnectionOnCallbackExceptionAsync(object? sender, CallbackExceptionEventArgs args)
        {
            _logger.SafeLogError(args.Exception, "Callback error");
            return Task.CompletedTask;
        }

        private Task ConnectionOnConnectionShutdownAsync(object? sender, ShutdownEventArgs args)
        {
            _logger.SafeLogInfo($"Disconnected from RabbitMQ ({args.ReplyText})");
            return Task.CompletedTask;
        }

        private Task ConnectionOnConnectionUnblockedAsync(object? sender, AsyncEventArgs args)
        {
            _logger.SafeLogInfo($"Connection unblocked");
            return Task.CompletedTask;
        }

        private Task ConnectionOnConnectionBlockedAsync(object? sender, ConnectionBlockedEventArgs args)
        {
            _logger.SafeLogInfo($"Connection blocked");
            return Task.CompletedTask;
        }

        private IConnection? _connection;
        private IChannel? _channel;

        private readonly RabbitMqPublisherOptions _options;
        private readonly int _batchSize;
        private readonly ILogger<RabbitMqPublisher>? _logger;

        private readonly List<ValueTask> _pendingTasks = new List<ValueTask>();

        // the tasks at the start of _pendingTasks already awaited
        private int _confirmedCount;

        private string _tableName = "";
        private string _routingKey = "";
    }
}