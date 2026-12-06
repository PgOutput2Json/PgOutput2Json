---
title: Redis
description: Publish PostgreSQL changes to Redis streams or Pub/Sub channels with PgOutput2Json.Redis.
---

PgOutput2Json.Redis publishes the changes as JSON messages to Redis streams (the default) or Pub/Sub channels.

> **Important:** First set up PostgreSQL as described in [Getting started](../../getting-started/).

## Set up Redis

You need a Redis server that your application can reach. This example uses one on localhost, on the default port `6379`.

## Create a .NET Worker Service

Create a .NET Worker Service project and add the following package reference:

```
dotnet add package PgOutput2Json.Redis
```

In your `Worker.cs`, use the following code to publish change events to Redis:

```csharp
using PgOutput2Json;
using PgOutput2Json.Redis;

public class Worker : BackgroundService
{
    private readonly ILoggerFactory _loggerFactory;

    public Worker(ILoggerFactory loggerFactory)
    {
        _loggerFactory = loggerFactory;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // This code assumes PostgreSQL and Redis are on localhost
        using var pgOutput2Json = PgOutput2JsonBuilder.Create()
            .WithLoggerFactory(_loggerFactory)
            .WithPgConnectionString("server=localhost;database=my_database;username=pgoutput2json;password=_your_password_here_")
            .WithPgPublications("my_publication")
            .UseRedis(options =>
            {
                options.StreamName = "my_stream";
                options.PublishMode = PublishMode.Stream;
                options.StreamNameSuffix = StreamNameSuffix.None; // or TableName, or TableNameAndPartition
                options.Redis.EndPoints.Add("localhost:6379");
            })
            .Build();

        await pgOutput2Json.StartAsync(stoppingToken);
    }
}
```

The messages are published to the stream of `options.StreamName`. If a stream name suffix is specified, the stream or channel name becomes dynamic, using the format: `stream_name:schema.table:partition`.

> **Note:** The table name is always qualified with the schema using the `.` character.

The output connects with its own copy of `options.Redis`, with `BacklogPolicy = BacklogPolicy.FailFast`. By default StackExchange.Redis keeps the commands issued while it is disconnected and sends them once it is connected again, after the ones that failed with the connection, so a stream would get later changes before the replay of the failed ones, and a consumer that keeps a watermark would skip that replay. When the connection fails, the publisher stops instead, and the batch is published again on a new connection. At most the batch size of commands wait for their answer: in a larger batch (a large transaction with `WithConfirmOnTransactionBoundary`) the next one waits for the oldest.
