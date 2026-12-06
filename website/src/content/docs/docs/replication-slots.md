---
title: Permanent replication slots
description: Keep the changes made while the worker is stopped with a permanent replication slot, and what a forgotten slot costs.
---

To get the changes made while the worker is stopped, use a permanent replication slot. A slot is a stream of the changes of one database, which PostgreSQL sends to a client in commit order, and keeps until the client confirms them.

Create it with `pg_create_logical_replication_slot`, in the database that has the tables:

```sql
SELECT * FROM pg_create_logical_replication_slot('my_slot', 'pgoutput');
```

The first argument is the name of the slot, which must be unique across all the databases of the cluster. The second is the logical decoding plugin, which must be `pgoutput`.

PostgreSQL saves the position of a slot only at checkpoints, so after a crash the slot can go back to an earlier log sequence number (LSN), and the recent changes are sent again when the server restarts. The client must therefore handle a change that arrives more than once: see [Delivery and deduplication](../deduplication/).

**Important:** A slot survives crashes and knows nothing about its consumer. Even when nothing is connected to it, it keeps the WAL its client has not confirmed, and the rows of the system catalogs that decoding may still need, which VACUUM then cannot remove. A forgotten slot therefore keeps WAL until the disk is full (unless `max_slot_wal_keep_size` is set: the slot is then invalidated), and in the worst case the database shuts down to prevent transaction ID wraparound. Drop a slot you no longer need:

```sql
SELECT * FROM pg_drop_replication_slot('my_slot');
```

To use the slot, give its name to the `PgOutput2JsonBuilder`:

```csharp
// ...
using var pgOutput2Json = PgOutput2JsonBuilder.Create()
    .WithLoggerFactory(_loggerFactory)
    .WithPgConnectionString("server=localhost;database=my_database;username=pgoutput2json;password=_your_password_here_")
    .WithPgPublications("my_publication")
    .WithPgReplicationSlot("my_slot")      // <-- slot specified here
//...
```
