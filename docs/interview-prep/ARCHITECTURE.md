# Architecture

![End-to-end architecture](diagrams/01-architecture.png)

## In one paragraph

PostgreSQL is the source of truth. Debezium reads its write-ahead log (WAL) and writes one Kafka topic per table. A single Flink SQL job joins those topics and keeps five aggregates up to date. It writes each change to a result topic, ClickHouse consumes those topics itself, and a Flask dashboard queries ClickHouse. No component ever polls the source tables after the first snapshot.

## Why each layer exists

| Layer | Job | What breaks without it |
|---|---|---|
| Postgres WAL + slot | Ordered record of every committed change, kept until consumed | You are back to polling `updated_at`, which misses deletes and in-between states |
| Debezium | Snapshot, then decode WAL into row events with before/after | You write and operate your own decoder |
| Kafka CDC topics | Durable, replayable buffer; decouples source from consumers | A slow consumer holds WAL on the production database |
| Schema Registry | Versioned contract; messages carry a schema id, not the schema | A column change silently breaks consumers |
| Flink | Stateful joins and aggregates that react to updates and deletes | ClickHouse would have to join and re-aggregate on every query |
| Kafka result topics | Decouple compute from serving; allow a second consumer | A ClickHouse outage stalls the Flink job |
| ClickHouse | Fast analytical reads at high concurrency | Dashboards hit Postgres |

## Guarantee per hop

This table is the most useful thing to be able to reproduce on a whiteboard.

| Hop | Guarantee | Where progress is stored | What absorbs a repeat |
|---|---|---|---|
| Postgres → Debezium | At-least-once | Slot's `confirmed_flush_lsn` and Connect's source offset | Nothing at this hop |
| Debezium → Kafka | At-least-once (exactly-once is available, not enabled) | `connect_offsets` topic, flushed every 60 s by default | **Nothing. This is the repo's main bug (G1)** |
| Kafka → Flink state | Exactly-once *within Flink* | Kafka offsets inside the checkpoint | State and offsets rewind together |
| Flink → Kafka | At-least-once (sink default) | Checkpoint | ReplacingMergeTree downstream |
| Kafka → ClickHouse | At-least-once | Kafka consumer group offsets | `ReplacingMergeTree(updated_at, is_deleted)` |

**Say it like this:** "End-to-end exactly-once is a property of the whole chain. At-least-once delivery plus an idempotent write gives the same result, and it's usually cheaper. This repo does that at the sink and misses it at the source."

## Ordering

- Postgres gives one total order: commit order, by LSN.
- Debezium keeps it per table, and Kafka keeps it **per partition**. Topics are keyed by primary key, so all changes to one row stay in order even with many partitions.
- Order **across tables** is lost: a payment can arrive before its rental. Flink copes because a regular join holds the unmatched row in state until the other side arrives.
- Result topics are keyed by result row key (`key.fields`), so a `d` always precedes its `c`.

## Latency (measured)

Five single inserts became visible in ClickHouse after **2.4, 5.7, 5.9, 5.8 and 5.9 s**.

- Commit to Debezium: 6 to 462 ms.
- Commit to Flink's output in Kafka: about 1 s in the sample I traced.
- The remaining ~5 s is ClickHouse batching. `stream_flush_interval_ms` is 7500 by default.

So to go faster, tune the ClickHouse flush first, not Flink. The trade-off is more, smaller parts and more merge work. The checkpoint interval does *not* add latency here, because the at-least-once Kafka sink doesn't wait for checkpoints. A transactional sink would.

## Target production architecture

Teal boxes are what I would add or change. The reasoning is in [DESIGN.md](DESIGN.md#3-gaps-and-how-to-talk-about-them).

![Target architecture](diagrams/04-target-architecture.png)
