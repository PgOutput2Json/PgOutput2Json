---
title: Getting started
description: Enable logical replication, create a replication user and a publication, and receive the first JSON change events in a .NET worker.
---

## Configure `postgresql.conf`

To enable logical replication, add the following setting in your `postgresql.conf`:

```
wal_level = logical

# If needed increase the number of WAL senders, replication slots.
# The default is 10 for both.
max_wal_senders = 10
max_replication_slots = 10
```

The defaults of the other settings are enough for a basic setup.

> **Note:** PostgreSQL must be restarted after changing this setting.

## Create a replication user

Create a user for replication:

```sql
CREATE USER pgoutput2json WITH
    PASSWORD '_your_password_here_'
    REPLICATION;
```

If the worker connects from another machine, allow this user's connections in `pg_hba.conf`, then reload the configuration: send `SIGHUP` to the PostgreSQL process, run `pg_ctl reload`, or run `SELECT pg_reload_conf();`.

## Create a publication

Connect to the database that has the tables, and create a publication with the tables and the changes to replicate:

```sql
CREATE PUBLICATION my_publication
    FOR TABLE my_table1, my_table2
    WITH (publish = 'insert, update, delete');
```

In the example code below, we'll assume the database name is `my_database`.

## Create a .NET Worker Service

Create a .NET Worker Service project and add the `PgOutput2Json` package:

```
dotnet add package PgOutput2Json
```

In your `Worker.cs`, add the following:

```csharp
using PgOutput2Json;

public class Worker : BackgroundService
{
    private readonly ILoggerFactory _loggerFactory;

    public Worker(ILoggerFactory loggerFactory)
    {
        _loggerFactory = loggerFactory;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var pgOutput2Json = PgOutput2JsonBuilder.Create()
            .WithLoggerFactory(_loggerFactory)
            .WithPgConnectionString("server=localhost;database=my_database;username=pgoutput2json;password=_your_password_here_")
            .WithPgPublications("my_publication")
            .WithMessageHandler((json, table, key, partition) =>
            {
                Console.WriteLine($"{table}: {json}");
                return Task.FromResult(true);
            })
            .Build();

        await pgOutput2Json.StartAsync(stoppingToken);
    }
}
```

> **Note:** This example uses a temporary replication slot, so it does not get the changes made while the worker was stopped. See [Permanent replication slots](../replication-slots/).

## Next

- [Change events](../change-events/): the JSON format, the message key and compact mode.
- [Outputs](../outputs/kafka/): send the changes to Kafka, RabbitMQ, Redis and others instead of handling them in your application.
- [Configuration](../configuration/): the builder's options.
