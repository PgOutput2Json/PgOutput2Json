---
title: Delivery and deduplication
description: Delivery is at-least-once. How replayed changes reach consumers, and how to deduplicate them with the e, tl, w and n key, also after a failover or a switch to another cluster.
---

Delivery is **at-least-once**. A batch of changes is confirmed to PostgreSQL only after the output has acknowledged it. After a failure or a restart, PostgreSQL replays everything that was not confirmed, and those changes are published again, in their original order.

A replay is usually one batch, but it can be more:

- A transaction that was interrupted part-way is replayed from its start.
- The position of a replication slot is persisted only at checkpoints, so after a PostgreSQL crash the slot can go back further.

Every message carries a deduplication key of four numbers, compared in this order: the epoch of the source (`"e"`), the timeline the transaction was committed on (`"tl"`), the transaction final LSN (`"w"`), and the message number within that transaction (`"n"`). The LSN orders the changes of one server; the timeline and the epoch keep the order after a failover and after a switch to another cluster (see below). Consumers use the key in one of two ways:

- **Apply changes idempotently.** Upsert and delete by key. Replayed changes arrive in order, so the result is the same.
- **Keep a watermark.** Remember the highest `(e, tl, w, n)` processed and skip anything at or below it. Keep one watermark per table, in each partition or stream you read: the order is guaranteed only there. On Kafka and Kinesis, a message the output rejects can arrive late and out of order; see those outputs.

The rows of the [initial data copy](../configuration/#initial-data-copy) have change type `"C"` and no position: `"w"`, `"n"` and `"tl"` are 0, and `"e"` is the epoch of the source. Upsert them by key and leave them out of the watermark. A copy that failed and started again publishes its rows again. While a table is being copied and synced, its changes are published behind the changes of the other tables, which is one more reason to keep the watermark per table.

The outputs that store data instead of forwarding messages (SQLite, MongoDB, DynamoDB) save their position with the data, and the changes replayed after a reconnect are skipped for them. They keep it per subscription, under `options.SubscriptionName`, which they require: give every source database and slot that writes into the same store its own name. A store of an earlier version has one position, which the first subscription takes. The position is the whole key, `e/tl/w/n` (the `w/n` of an earlier version counts as epoch 0 with no timeline, until the next batch saves the whole key), so after a failover or a switch to another cluster that has the `pgoutput2json` tables, no new change is skipped. If a source database is restored from a backup on the same timeline, or is replaced by a cluster without those tables, its positions can start again lower, and the saved position would skip its changes: stop the listener, delete the position (the key `Position:<subscription name>` in `__pg2j_config`: a row in SQLite, a document in MongoDB, an item in DynamoDB), and start it again. Its changes are then written again from where the slot is. The message outputs publish them again, except a single RabbitMQ stream with [`UseDeduplication`](../outputs/rabbitmq-streams/#deduplication). The ClickHouse output saves no position: every row it writes carries the whole key as its version, so a replayed change changes nothing.

### Failover and switching to another cluster

A promoted standby starts a new timeline. If it had not received all the changes of the old primary, it writes its own changes at the LSNs the old primary used after the switch, so the LSN alone no longer orders them. The `"tl"` of a change is the timeline its LSN falls on in the server's timeline history: a change from before the switch that is published again after the failover keeps its key, and the changes of the new timeline come after every change of the old one.

The slot must survive the failover too. Before PostgreSQL 17 a logical slot exists only on the primary: a slot created on the new primary starts there, and the changes the standby received but the listener had not confirmed are not published. With PostgreSQL 17, create the slot as a failover slot, `pg_create_logical_replication_slot('my_slot', 'pgoutput', false, false, true)`, and set `sync_replication_slots = on` on the standby (with `hot_standby_feedback = on`, a `primary_slot_name`, and a `dbname` in `primary_conninfo`), so the standby keeps a copy of the slot. Set `synchronized_standby_slots` on the primary as well: it then sends a change to the listener only after the standby has it, so the listener never publishes a change the new primary does not have. Before PostgreSQL 17, Patroni's permanent slots or the `pg_failover_slots` extension keep a copy of the slot on the standbys.

Another cluster (for example the new cluster of a blue/green switch, filled by logical replication) has its own LSNs and timelines. The listener keeps an epoch per slot in the source database (`pgoutput2json.source_epoch`), with the cluster's system identifier. When it finds another system identifier there, it moves to the next epoch, and the changes of the new cluster come after every change of the old one. **Replicate the tables of the `pgoutput2json` schema to the new cluster** (a publication `FOR ALL TABLES` has them, a list of tables must name them): they hold the epoch, and the table states of the [initial data copy](../configuration/#initial-data-copy), without which every table is copied again. Then [create the slot](../replication-slots/) on the new cluster, with the same name, after the writes on the old cluster have stopped and the listener has published everything up to there, and before the applications write to the new cluster; and move the listener. To create the slot earlier, without stopping the writes in between, turn on `WithSkipReplicatedChanges()`: the slot then also gets the changes the new cluster applies from the old one, which the listener has published from there, and it skips them (a subscription applies them with a replication origin). Move the listener once it has published everything from the old cluster.

A standby promoted by hand and then subscribed to the old cluster keeps its system identifier (`pg_createsubscriber`, PostgreSQL 17, gives it a new one), so it is the same epoch on a higher timeline. Its changes come after the old cluster's, but the way back does not: the old cluster is still on the lower timeline. Before the listener connects to it again, tell the listener it is another source by overwriting the stored system identifier, on the cluster it will connect to, after the replication from the other cluster has stopped (it would bring the row back):

```sql
UPDATE pgoutput2json.source_epoch SET system_identifier = 'switched' WHERE slot_name = 'my_slot';
```

On its next connect the listener finds an identifier that is not the server's, moves to the next epoch, and stores the real one again. The same works for any switch the listener cannot recognize, such as a clone of the cluster.

If an output's position is from a later epoch or timeline than the source's (the source has lost its epoch, or is behind the server the output was fed from), every change would be skipped as a duplicate. The listener stops with an error instead.
