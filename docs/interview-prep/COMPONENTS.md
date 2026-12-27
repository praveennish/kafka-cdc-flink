# Components

![Component view](diagrams/02-components.png)

## 1. PostgreSQL (source)

Files: `docker-compose.yml` (server flags), `postgres/init/01-restore-dvdrental.sh`.

| Setting | Why it matters |
|---|---|
| `wal_level=logical` | Puts enough in the WAL to decode rows. Changing it needs a restart |
| `max_replication_slots`, `max_wal_senders` = 10 | Each connector uses one of each |
| `CREATE PUBLICATION dbz_publication FOR TABLE ...` | Server-side filter. Explicit list, created by the database owner, so the connector doesn't need rights to create it (`publication.autocreate.mode: disabled`) |
| `REPLICA IDENTITY FULL` | Logs the whole old row on update and delete |
| `dbz_heartbeat` table | Published but not captured, so it moves the slot without producing row events |

**Replication slot.** A server-side bookmark. Postgres won't remove WAL the slot still needs, so a stopped consumer loses nothing but can fill the disk.
- `restart_lsn`: oldest WAL that must be kept.
- `confirmed_flush_lsn`: how far the consumer says it is done.

**Replica identity.**

| Mode | Old row contains | Consequence |
|---|---|---|
| DEFAULT | Primary key only | `before` is null on a normal update |
| FULL | All columns | Flink can retract. Costs WAL volume on updates and deletes |

Flink's Debezium format needs `before`. **Measured:** switching `customer` to DEFAULT and updating one row put the job in a permanent restart loop: *"The "before" field of UPDATE message is null"*.

**Why the heartbeat?** The slot covers the whole server's WAL. If captured tables are quiet while something else writes, the connector has nothing to acknowledge and WAL piles up. The heartbeat gives it something every 10 s.

## 2. Debezium on Kafka Connect (capture)

File: `debezium/postgres-connector.json`.

| Property | Value | Meaning |
|---|---|---|
| `plugin.name` | `pgoutput` | Built into Postgres; nothing to install |
| `topic.prefix` | `dvdrental` | Topics become `dvdrental.public.payment` |
| `table.include.list` | 7 tables | Must agree with the publication |
| `slot.name` | `dbz_dvdrental_slot` | One slot per connector |
| `snapshot.mode` | not set, so `initial` | Snapshot once if no offset exists, then stream |
| `tombstones.on.delete` | `false` | No null-value record after a delete, so log compaction can't remove deleted keys |
| `time.precision.mode` | `connect` | Millisecond timestamps, matching `TIMESTAMP(3)`. Microseconds are lost |
| `heartbeat.interval.ms` + `action.query` | 10 s | See above |

**Event shape** (simplified; real messages carry more `source` fields):

```json
{"before": {"payment_id": 32104, "amount": "2.00"},
 "after":  {"payment_id": 32104, "amount": "3.00"},
 "source": {"lsn": 32435864, "table": "payment", "...": "..."},
 "op": "u"}
```

`op`: `r` snapshot read, `c` create, `u` update, `d` delete, `t` truncate. On the wire, `amount` is Avro bytes with a decimal logical type.

**Kafka Connect.** Runs connectors and stores all its state in three compacted topics: configs, offsets, statuses. Workers are stateless, so a cluster can move a failed task. The Postgres connector always runs **one task**: a slot has one reader. More throughput comes from splitting tables over several connectors and slots.

## 3. Schema Registry

- A message is one magic byte, a 4-byte schema id, then Avro. The registry maps id to schema.
- Subject per topic, for example `dvdrental.public.payment-value`.
- Compatibility here is `BACKWARD` (measured, the default): a consumer on the new schema can read old data.
- **Measured:** `ALTER TABLE payment ADD COLUMN note text` registered version 2 and the job kept running, ignoring the new column.

| Source change | Effect | Safe process |
|---|---|---|
| Add nullable column | Works | None needed |
| Add `NOT NULL` column with no default | Registry rejects it under BACKWARD; connector task fails | Add nullable, backfill, then constrain |
| Drop or rename a column Flink reads | Registry may allow it; the field reads as null, so sums go quietly wrong | Expand and contract: add new, dual-write, move consumers, drop old |
| Change type | Often incompatible | New column or new topic version |

Only the first row was tested here.

## 4. Kafka

Files: `docker-compose.yml` (`kafka` service).

- One broker in KRaft mode (Raft-based metadata, no ZooKeeper).
- Topics are auto-created: 1 partition, replication factor 1, `cleanup.policy=delete`, 7-day retention (measured on my run).
- Seven CDC topics in, five result topics out, plus Connect internals and `_schemas`.
- The advertised listener is `kafka:9092`, so clients on your laptop can't connect even though the port is published. A second, external listener would fix that (from config).

**Two sets of offsets, often confused:**

| | Source offset | Consumer offset |
|---|---|---|
| Whose | Debezium's position in the **database** (LSN) | A consumer's position in a **topic** |
| Stored in | `connect_offsets` | `__consumer_offsets`, or Flink's checkpoint |

Flink restores from its checkpoint, not from the consumer group. Group offsets are only published for monitoring.

## 5. Flink

File: `flink/sql/pipeline.sql`. One job, `cdc-analytics`, five `INSERT`s in one `STATEMENT SET`, so sources are read once and shared.

![Flink topology, from the actual query plan](diagrams/03-flink-topology.png)

**Changelog streams.** Each record carries a kind: `+I` insert, `-U` update-before, `+U` update-after, `-D` delete. An update becomes `-U` then `+U`. `SUM_RETRACT` subtracts the first and adds the second.

**Example.** February total is 100. A payment changes from 10 to 7. Flink applies −10 and +7, then emits a retraction of 100 and a new row with 97.

**State.** Regular joins keep both sides forever: inventory, rentals, payments, all of it. It lives on the TaskManager heap. Checkpoints were about 9 MB here.

**Things worth knowing in the SQL:**

- *Grouping by id, name as `MAX()`* (lines 179-187, 207-213). Grouping by name would make a rename delete one group and create another under the same sink key, with no order guaranteed between them. This is a genuinely good design point to raise.
- *Statement set.* Five outputs share one set of Kafka reads.
- *`payment` declares no primary key* (line 26) and leaves `payment_id` out. The other six tables declare one. That is the root of G1.
- *Top-N runs on a single subtask* because it is a global ranking. It is the scaling bottleneck. Fix: pre-rank per bucket, then merge.
- *The watermark does nothing.* See below.

**The watermark finding (measured).** The README says a 30-day watermark is needed because a tighter one dropped ~19% of revenue. In the current query that isn't so:

- The plan shows `WindowTableFunction → Join → GroupAggregate`. A regular join comes before the grouping, so this is an ordinary aggregate, not a window aggregate.
- Watermarks matter to operators that wait for or discard by event time. None here does.
- I set the watermark to 1 second, which makes 14,374 of 14,596 rows late. The result was still exactly 14,596 payments and 61,312.04.

The likely history is that an earlier version of the query used a real window aggregate. The cost of the current shape is that **window state is never cleaned up**.

## 6. ClickHouse

File: `clickhouse/init.sql`. Three objects per result:

```
Kafka engine table  →  materialized view  →  ReplacingMergeTree table
(a consumer)           (insert trigger)      (the data)
```

- **Kafka engine table**: not storage, a consumer. Reading it by hand moves the offsets.
- **Materialized view**: a trigger that runs on each inserted block. It picks `before` for `d` and `after` otherwise, and sets `is_deleted`.
- **`ReplacingMergeTree(updated_at, is_deleted)`**: for rows with the same `ORDER BY` key, keeps the highest `updated_at`. If that row is a delete, the key disappears.
- **`ORDER BY` is the identity key** for deduplication. ClickHouse primary keys don't enforce uniqueness.
- **`final = 1`** is set server-wide (`docker-compose.yml`, `clickhouse-final`), so plain `SELECT`s deduplicate at read time.
- **`min_age_to_force_merge_seconds = 30`** and the cleanup settings make old versions physically disappear soon after.

**Why not `upsert-kafka`?** It signals a delete with a null value (tombstone), which the Kafka engine ignores, so deleted rows would live forever. The repo writes `debezium-json` to get an explicit `d` (`pipeline.sql`, lines 87-93).

## 7. init, generator, dashboard, AKHQ

- **init** (`scripts/init.sh`): DDL, then `PUT` connector config (idempotent), then submit the job if it isn't `RUNNING`. It checks the job afterwards because `sql-client` exits 0 even on failure.
- **generator**: inserts, updates and deletes only its own rows. Behind the `load` profile.
- **dashboard**: eight queries per refresh plus the time, polled every 2 s. Fine for one viewer; add caching for many.
- **AKHQ**: a UI for topics, consumer groups, schemas and connectors.
