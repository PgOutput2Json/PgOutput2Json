---
title: RabbitMQ
description: Publish PostgreSQL changes to a RabbitMQ topic exchange with PgOutput2Json.RabbitMq.
---

The example assumes a RabbitMQ server on the default port, with the default `guest`/`guest` user allowed from localhost.

> **Important:** First set up PostgreSQL as described in [Getting started](../../getting-started/).

## Create a topic exchange

Create a durable exchange of type `topic` for the messages. The example calls it `my_exchange`, in the `/` virtual host.

## Create a queue and bind it to the exchange

Create a durable queue named `my_queue` and bind it to the exchange with the routing key `public.#`, so that it gets the messages of every table in the `public` schema (for another schema, use its name).

## Create a .NET Worker Service

Create a .NET Worker Service project and add the following package reference:

```
dotnet add package PgOutput2Json.RabbitMq
```

In your `Worker.cs`, add the following code:

```csharp
using PgOutput2Json;
using PgOutput2Json.RabbitMq;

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
            .UseRabbitMq(options =>
            {
                options.HostNames = [ "localhost" ];
                options.Username = "guest";
                options.Password = "guest";
                options.VirtualHost = "/";
                options.ExchangeName = "my_exchange";

                // set to true for persistent messages
                options.UsePersistentMessagesByDefault = false;
            })
            .Build();

        await pgOutput2Json.StartAsync(stoppingToken);
    }
}
```

Run it, and with a little luck you'll see JSON messages arrive in `my_queue` when you change a row in a table of `my_publication`.
The routing key is `schema.table.key_partition`. `key_partition` is `0` unless you give the table a number of partitions in `options.TablePartitionCounts`.

## Batch size

At the end of every batch the listener waits for the confirms of RabbitMQ (publisher confirms). `UseRabbitMq` therefore sets the batch size to 1,000 changes (the default of the library is 100). In our [benchmark](https://github.com/PgOutput2Json/PgOutput2Json/tree/main/src/PgOutput2Json.Benchmark), with a durable queue bound to the exchange, the initial copy and the stream ran at about 31,000 rows per second with batches of 1,000, and at about 24,000 and 21,000 with batches of 100 (measured on a Hetzner CX33, a cost-optimized cloud server with 4 shared vCPUs and 8 GB RAM, with PostgreSQL and RabbitMQ in Docker on the same machine). Larger batches added nothing: RabbitMQ itself used most of the CPU, routing and confirming every message, also when the messages were not persistent. For more throughput, use [RabbitMQ Streams](../rabbitmq-streams/). To use another size, call `WithBatchSize` after `UseRabbitMq`. A batch that is not full is still confirmed after the batch wait time (100 ms by default). At most the batch size of messages wait for their confirm: in a larger batch (a large transaction with `WithConfirmOnTransactionBoundary`) the next message waits for the oldest confirm, so a broker that blocks publishers holds the listener back, in order, instead of the messages piling up.
