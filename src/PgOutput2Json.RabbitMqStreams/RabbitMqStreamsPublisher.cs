using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace PgOutput2Json.RabbitMqStreams
{
    public class RabbitMqStreamsPublisher: MessagePublisher
    {
        public RabbitMqStreamsPublisher(RabbitMqStreamsPublisherOptions options, int batchSize, ILoggerFactory? loggerFactory = null)
        {
            _options = options;
            _batchSize = batchSize;

            _loggerStreamSystem = loggerFactory?.CreateLogger<StreamSystem>();
            _loggerProducer = loggerFactory?.CreateLogger<Producer>();
            _logger = loggerFactory?.CreateLogger<RabbitMqStreamsPublisher>();
        }

        public override async Task<(ulong, ulong)> GetLastPublishedWalSeqAsync(CancellationToken token)
        {
            var position = await GetLastPublishedPositionAsync(token).ConfigureAwait(false);

            return (position.TxFinalLsn, position.MessageNo);
        }

        /// <summary>
        /// The position ("e", "tl", "w" and "n") of the last message in the stream, which only this listener writes (a single
        /// stream, without the initial copy): the listener skips the replayed changes up to it. Zeros for an empty stream.
        /// </summary>
        public override async Task<(uint Epoch, uint Timeline, ulong TxFinalLsn, ulong MessageNo)> GetLastPublishedPositionAsync(CancellationToken token)
        {
            if (!_options.UseDeduplication) return default;

            var streamSystem = await EnsureStreamSystemAsync().ConfigureAwait(false);

            try
            {
                // only to know if the stream is empty: the committed chunk can be one of the offsets that consumers
                // store on the server, which are in the log too, after the last message
                (await streamSystem.StreamStats(_options.StreamName).ConfigureAwait(false)).CommittedChunkId();
            }
            catch (OffsetNotFoundException)
            {
                return default;
            }

            var last = new TaskCompletionSource<Message>(TaskCreationOptions.RunContinuationsAsynchronously);

            // the chunk the consumer starts with: OffsetTypeLast is the last chunk of messages
            ulong? lastChunk = null;

            var consumer = await Consumer.Create(new ConsumerConfig(streamSystem, _options.StreamName)
            {
                OffsetSpec = new OffsetTypeLast(),
                ClientProvidedName = $"{_options.StreamSystemConfig.ClientProvidedName}-position",
                MessageHandler = (_, _, context, message) =>
                {
                    lastChunk ??= context.ChunkId;

                    if (context.ChunkId == lastChunk && context.Offset == context.ChunkId + context.ChunkMessagesCount - 1)
                    {
                        last.TrySetResult(message);
                    }

                    return Task.CompletedTask;
                },
            }).ConfigureAwait(false);

            try
            {
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);

                timeout.CancelAfter(_options.LastPositionTimeout);

                Message message;

                try
                {
                    message = await last.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!token.IsCancellationRequested)
                {
                    throw new TimeoutException($"The last message of the stream {_options.StreamName} did not arrive in {_options.LastPositionTimeout}");
                }

                var position = ReadPosition(message.Data.Contents)
                    ?? throw new InvalidOperationException($"The last message of the stream {_options.StreamName} has no \"w\" and \"n\": with UseDeduplication only the listener may write to it");

                _logger?.LogInformation("Last position in {StreamName}: {Position}", _options.StreamName, position);

                return position.ToTuple();
            }
            finally
            {
                await consumer.Close().ConfigureAwait(false);
            }
        }

        /// <summary>
        /// The "e", "tl", "w" and "n" of a message of the listener, null if it has not "w" and "n". A message of an earlier
        /// version has no "e" and "tl": epoch 0, with the timeline not known.
        /// </summary>
        internal static StorePosition? ReadPosition(System.Buffers.ReadOnlySequence<byte> json)
        {
            try
            {
                var reader = new Utf8JsonReader(json);

                if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject) return null;

                ulong? w = null, n = null;
                uint? e = null, tl = null;

                while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
                {
                    var isW = reader.ValueTextEquals("w"u8);
                    var isN = reader.ValueTextEquals("n"u8);
                    var isE = reader.ValueTextEquals("e"u8);
                    var isTl = reader.ValueTextEquals("tl"u8);

                    if (!reader.Read()) return null;

                    if (isW || isN)
                    {
                        // not a number of the listener (negative, a fraction, too large): not its message
                        if (reader.TokenType != JsonTokenType.Number || !reader.TryGetUInt64(out var value)) return null;

                        if (isW) w = value; else n = value;
                    }
                    else if (isE || isTl)
                    {
                        if (reader.TokenType != JsonTokenType.Number || !reader.TryGetUInt32(out var value)) return null;

                        if (isE) e = value; else tl = value;
                    }
                    else
                    {
                        reader.Skip();
                    }

                    // they come first, after "c"
                    if (w != null && n != null && e != null && tl != null) break;
                }

                return w != null && n != null ? new StorePosition(e ?? 0, tl ?? 0, w.Value, n.Value) : null;
            }
            catch (JsonException)
            {
                return null;
            }
        }

        public async override Task PublishAsync(JsonMessage jsonMsg, CancellationToken token)
        {
            // the message keeps its bytes until it is confirmed, so they are its own; made without a string of the JSON
            var body = Utf8Buffer.ToArray(jsonMsg.Json);

            var messageId = _options.WriteTableNameToMessageKey
                ? string.Join("", jsonMsg.TableName, jsonMsg.KeyKolValue.ToString())
                : jsonMsg.KeyKolValue.ToString();

            var msg = new Message(body)
            {
                Properties = new RabbitMQ.Stream.Client.AMQP.Properties { MessageId = messageId },
            };

            var partitionKey = jsonMsg.PartitionKolValue.Length > 0 ? jsonMsg.PartitionKolValue.ToString() : null;

            if (partitionKey != null)
            {
                msg.ApplicationProperties = new RabbitMQ.Stream.Client.AMQP.ApplicationProperties
                {
                    { ApplicationProperties.PartitionKey, partitionKey }
                };
            }

            // What the message takes in a publish frame, at most: not Message.Size, which boxes three properties on
            // every call (the client asks for it once more for each list), but its parts and an upper bound of the AMQP
            // encoding around them. Never less than the client counts, so a list cut by it is one the client takes.
            var frameBytes = FrameBytes(body, messageId, partitionKey);

            if (frameBytes + FrameHeaderBytes > _options.MaxFrameSize)
            {
                throw new InvalidOperationException($"A message of {body.Length} bytes of table {jsonMsg.TableName} does not fit in a frame of the stream (MaxFrameSize, {_options.MaxFrameSize}): raise stream.frame_max on the server, and MaxFrameSize with it");
            }

            var producer = await EnsureProducerAsync().ConfigureAwait(false);

            lock (_confirmationLock)
            {
                // A failed confirmation must fail the batch. Replacing the faulted source would lose the failure,
                // and since the failed message is never counted as confirmed, the confirm would hang forever.
                if (_confirmationTaskCompletionSource?.Task.Exception is { } failure)
                {
                    throw failure.InnerException ?? failure;
                }

                _unconfirmedCount++;

                if (_confirmationTaskCompletionSource == null || _confirmationTaskCompletionSource.Task.IsCompleted)
                {
                    _confirmationTaskCompletionSource = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                }
            }

            if (_options.IsSuperStream)
            {
                // a super stream routes each message to its partition
                await producer.Send(msg).ConfigureAwait(false);
            }
            else
            {
                // sent in lists of MessageBufferSize: the client sends what it has as soon as it can, so messages that come
                // a little slower than it sends would go a few in a frame, with a write and a wake-up of a thread for each.
                // The client takes a list only if it fits in one frame and has at most MaxInFlight (the batch size)
                // messages; it logs a list it refuses and never sends it, so the batch would fail on the confirm
                // timeout, and again on every replay
                if (_pending.Count > 0 && _pendingFrameBytes + frameBytes + FrameHeaderBytes > _options.MaxFrameSize)
                {
                    await SendPendingAsync(producer).ConfigureAwait(false);
                }

                _pending.Add(msg);
                _pendingFrameBytes += frameBytes;

                if (_pending.Count >= Math.Min(_options.MessageBufferSize, _batchSize)) await SendPendingAsync(producer).ConfigureAwait(false);
            }

            if (_logger != null && _logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug("Published to {StreamName}: {Body}", _options.StreamName, jsonMsg.Json.ToString());
            }
        }

        private async Task SendPendingAsync(Producer producer)
        {
            // the client keeps the list, so the next messages go in a new one
            var messages = _pending;

            _pending = new List<Message>(_options.MessageBufferSize);
            _pendingFrameBytes = 0;

            await producer.Send(messages).ConfigureAwait(false);
        }

        public async override Task ConfirmAsync(CancellationToken token)
        {
            _checkProducer = true;

            if (_pending.Count > 0 && _producer != null) await SendPendingAsync(_producer).ConfigureAwait(false);

            // only PublishAsync can create the source, ConfirmAsync is never called in parallel
            if (_confirmationTaskCompletionSource != null)
            {
                using (token.Register(() => _confirmationTaskCompletionSource.TrySetCanceled(token)))
                {
#pragma warning disable VSTHRD003 // Avoid awaiting foreign Tasks

                    await _confirmationTaskCompletionSource.Task.ConfigureAwait(false);

#pragma warning restore VSTHRD003 // Avoid awaiting foreign Tasks
                }
            }
        }

        public override async ValueTask DisposeAsync()
        {
            if (_producer != null)
            {
                try
                {
                    await _producer.Close()
                        .ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger?.LogError(ex, "Error closing RabbitMq StreamSystem");
                }
            }

            if (_streamSystem != null && !_streamSystem.IsClosed)
            {
                try
                {
                    await _streamSystem.Close()
                        .ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger?.LogError(ex, "Error closing RabbitMq StreamSystem");
                }
            }

            _producer = null;
            _streamSystem = null;
        }

        private async Task<StreamSystem> EnsureStreamSystemAsync()
        {
            if (_streamSystem != null && !_streamSystem.IsClosed) return _streamSystem;

            _logger?.LogInformation("Creating stream system");

            _streamSystem = await StreamSystem.Create(_options.StreamSystemConfig, _loggerStreamSystem)
                .ConfigureAwait(false);

            _logger?.LogInformation("Created stream system");

            return _streamSystem;
        }

        private async Task<Producer> EnsureProducerAsync()
        {
            // IsOpen is not cheap, so it is asked once a batch: a producer that closes in a batch fails its sends or
            // its confirmations, which fails the batch, and the listener connects again with a new publisher
            if (_producer != null && (!_checkProducer || _producer.IsOpen()))
            {
                _checkProducer = false;
                return _producer;
            }

            _checkProducer = false;

            var streamSystem = await EnsureStreamSystemAsync().ConfigureAwait(false);

            _logger?.LogInformation("Creating producer for: {StreamName}", _options.StreamName);

            _producer = await Producer.Create(
                new ProducerConfig(streamSystem, _options.StreamName)
                {
                    SuperStreamConfig = _options.IsSuperStream ? _options.SuperStreamConfig : null,
                    MaxInFlight = _batchSize,
                    MessagesBufferSize = _options.MessageBufferSize,
                    ClientProvidedName = $"{_options.StreamSystemConfig.ClientProvidedName}-producer",
                    ReconnectStrategy = new NoReconnectStrategy(),
                    ConfirmationHandler = confirmation =>
                    {
                        switch (confirmation.Status)
                        {
                            case ConfirmationStatus.Confirmed:
                                lock (_confirmationLock)
                                {
                                    _unconfirmedCount--;
                                    if (_unconfirmedCount == 0)
                                    {
                                        _confirmationTaskCompletionSource?.TrySetResult();
                                    }
                                }

                                break;

                            case ConfirmationStatus.StreamNotAvailable:
                            case ConfirmationStatus.InternalError:
                            case ConfirmationStatus.AccessRefused:
                            case ConfirmationStatus.PreconditionFailed:
                            case ConfirmationStatus.PublisherDoesNotExist:
                            case ConfirmationStatus.UndefinedError:
                            case ConfirmationStatus.ClientTimeoutError:
                                lock (_confirmationLock)
                                {
                                    _confirmationTaskCompletionSource?.TrySetException(new Exception(
                                        $"Stream {confirmation.Stream} Message {confirmation.PublishingId} failed with {confirmation.Status}"));
                                }
                                break;
                            default:
                                throw new ArgumentOutOfRangeException();
                        }

                        return Task.CompletedTask;
                    },
                },
                _loggerProducer
            )
            .ConfigureAwait(false);

            _logger?.LogInformation("Created producer for: {StreamName}", _options.StreamName);

            return _producer;
        }

        private StreamSystem? _streamSystem;
        private Producer? _producer;
        private bool _checkProducer = true;

        private List<Message> _pending = [];

        // the bytes the pending messages take in a publish frame
        private long _pendingFrameBytes;

        // a publish frame: its length, key, version, publisher id and message count; and for each message, its
        // publishing id and length
        internal const int FrameHeaderBytes = 4 + 2 + 2 + 1 + 4;
        internal const int FrameBytesPerMessage = 8 + 4;

        // the AMQP sections of a message besides the bytes of its body, message id and partition key: the descriptors,
        // type codes and lengths of the data, the 13 properties (all null but the message id) and the one application
        // property, about 80 bytes
        internal const int AmqpBytesPerMessage = 128;

        internal static int FrameBytes(byte[] body, string messageId, string? partitionKey) => body.Length
            + Encoding.UTF8.GetByteCount(messageId)
            + (partitionKey == null ? 0 : Encoding.UTF8.GetByteCount(partitionKey))
            + AmqpBytesPerMessage
            + FrameBytesPerMessage;

        private int _unconfirmedCount = 0;
        private TaskCompletionSource? _confirmationTaskCompletionSource;

        private readonly object _confirmationLock = new();

        private readonly RabbitMqStreamsPublisherOptions _options;
        private readonly int _batchSize;

        private readonly ILogger<StreamSystem>? _loggerStreamSystem;
        private readonly ILogger<Producer>? _loggerProducer;
        private readonly ILogger<RabbitMqStreamsPublisher>? _logger;
    }
}