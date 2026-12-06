---
title: RabbitMQ Streams
description: Publish PostgreSQL changes to RabbitMQ streams and super streams with PgOutput2Json.RabbitMqStreams.
---

RabbitMQ Streams needs a stream, and the stream protocol enabled in RabbitMQ, instead of an exchange and queues.

> **Important:** First set up PostgreSQL as described in [Getting started](../../getting-started/).

## Set up RabbitMQ Streams

Enable the stream plugin (`rabbitmq-plugins enable rabbitmq_stream`), which serves the stream protocol, on port 5552 by default.

Create a stream, for example `my_stream`, in the management UI or from the command line.

## Create a .NET Worker Service

Create a .NET Worker Service project and add the following package reference:

```
dotnet add package PgOutput2Json.RabbitMqStreams
```

In your `Worker.cs`, add the following code to use RabbitMQ Streams:

```csharp
using PgOutput2Json;
using PgOutput2Json.RabbitMqStreams;

public class Worker : BackgroundService
{
    private readonly ILoggerFactory _loggerFactory;

    public Worker(ILoggerFactory loggerFactory)
    {
        _loggerFactory = loggerFactory;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // This code assumes PostgreSQL and RabbitMQ are on localhost
        using var pgOutput2Json = PgOutput2JsonBuilder.Create()
            .WithLoggerFactory(_loggerFactory)
            .WithPgConnectionString("server=localhost;database=my_database;username=pgoutput2json;password=_your_password_here_")
            .WithPgPublications("my_publication")
            .UseRabbitMqStreams(options =>
            {
                options.StreamName = "my_stream";
                options.StreamSystemConfig.UserName = "guest";
                options.StreamSystemConfig.Password = "guest";
                options.StreamSystemConfig.VirtualHost = "/";
                options.StreamSystemConfig.Endpoints =
                [
                    new IPEndPoint(IPAddress.Loopback, 5552)
                ];
            })
            .Build();

        await pgOutput2Json.StartAsync(stoppingToken);
    }
}
```

While the service runs, the changes to the tables of `my_publication` are published to `my_stream`.

## Super streams and compact mode

In compact mode (`JsonWriteMode.Compact`), row values are sent without column names, and the schema (`"s"`) comes only with the first row of a table after a connect or a table change. A super stream spreads the rows of a table across its partitions, so the schema lands in only one partition.

With compact mode on a super stream, consumers must therefore share the last schema per table across all partitions, for example in a common store. A single (non-super) stream has no such limitation.

## Batch size

The producer has up to one batch of messages in flight, and the listener waits for their confirmations at the end of the batch. `UseRabbitMqStreams` therefore sets the batch size to 10,000 changes (the default of the library is 100). In our [benchmark](https://github.com/PgOutput2Json/PgOutput2Json/tree/main/src/PgOutput2Json.Benchmark) the initial copy ran at about 170,000 rows per second and the stream at about 100,000 with batches of 10,000, and at about 68,000 and 42,000 with batches of 100 (measured on a Hetzner CX33, a cost-optimized cloud server with 4 shared vCPUs and 8 GB RAM, with PostgreSQL and RabbitMQ in Docker on the same machine). To use another size, call `WithBatchSize` after `UseRabbitMqStreams`. A batch that is not full is still confirmed after the batch wait time (100 ms by default). After an error, the unconfirmed messages of the batch are sent again.

The messages go to the client in lists of `options.MessageBufferSize` (100 by default), each of which is one frame. A list is sent earlier if the next message would not fit in the frame, whose limit is `options.MaxFrameSize` (1,048,576 bytes, the server's default `stream.frame_max`; set it to the server's value if that is different), and it never has more messages than the batch size. A message that does not fit in a frame by itself fails the batch, with an error that says so. A super stream gets the messages one by one, since it routes each message to its partition.

## Deduplication

By default the changes that PostgreSQL replays after a reconnect are published again, and consumers deduplicate on the key (`e`, `tl`, `w`, `n`). On a single stream that only this listener writes to, `options.UseDeduplication = true` keeps them out of the stream: when it connects, the publisher reads the key of the last message in the stream, and the listener skips the changes up to it. The last message of an earlier version has only `w` and `n`, which count as epoch 0 with no timeline.

It cannot be used with a super stream or with the initial data copy: `Build()` throws. It needs RabbitMQ 3.11 or later.
