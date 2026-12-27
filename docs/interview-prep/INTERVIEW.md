# Interview guide

1. [How to present this repo](#1-how-to-present-this-repo)
2. [Your opening answers](#2-your-opening-answers)
3. [The three stories that set you apart](#3-the-three-stories-that-set-you-apart)
4. [CDC fundamentals](#4-cdc-fundamentals) · [Debezium and Postgres](#5-debezium-and-postgres) · [Kafka](#6-kafka) · [Flink](#7-flink) · [ClickHouse](#8-clickhouse)
5. [Architect scenarios](#9-architect-scenarios)
6. [Traps](#10-traps), [numbers](#11-numbers-to-know), [drill](#12-self-test), [questions to ask](#13-questions-to-ask-them)

Say the answers out loud. Bold text is the part to land first; the rest is for follow-ups.

## 1. How to present this repo

You didn't write it, so say so. It costs nothing and protects you when they dig:

> "I used an open-source CDC pipeline as a study case: Postgres, Debezium, Kafka, Flink and ClickHouse. I analysed how it behaves when things fail and worked out what it would need for production."

Then be careful with verbs. The failure results in these notes were produced while preparing them, so **run the drills in [DESIGN.md section 7](DESIGN.md#7-reproduce-the-drills) yourself** before you say "I tested". It takes about 30 minutes, and you'll answer follow-ups far better for having seen it. Bring your own production stories for "tell me about a time" questions.

## 2. Your opening answers

**30 seconds: what is it?**

> "It streams changes from Postgres into ClickHouse within seconds. Debezium reads the write-ahead log and publishes each row change to Kafka. Flink joins those streams and maintains aggregates, including when rows are updated or deleted. ClickHouse consumes the results and serves dashboards. After the first snapshot, nothing queries the source tables."

**2 minutes: walk me through it.** Draw five boxes, left to right, then add:

1. *Source:* logical WAL, a publication, and a slot that remembers our position.
2. *Capture:* snapshot first, then stream from the same LSN, so there's no gap.
3. *Log:* one topic per table, keyed by primary key, so changes to a row stay in order. Avro with a registry for the contract.
4. *Compute:* an update becomes a retraction plus a new value, so sums stay right.
5. *Serve:* ClickHouse appends versions and ReplacingMergeTree keeps the newest.
6. *Finish on guarantees:* "Every hop is at-least-once, so correctness depends on idempotent consumers. The sink here is idempotent. The source isn't, and that's the first thing I'd fix."

Ending there invites the question you're best prepared for.

## 3. The three stories that set you apart

**Story 1: the crash that inflates revenue.**
> "Connect saves its position every 60 seconds. Kill it in between and Debezium re-sends the last few events. The Flink table for payments has no primary key, so repeats count as new payments. Five payments of 10 became 50 of extra revenue, permanently, with no error. It even put the wrong customer at the top of the ranking. ReplacingMergeTree can't fix it, because the total was already wrong upstream. Declaring the key and turning on changelog dedup fixes it."

*Shows:* you know exactly-once is about the whole chain.

**Story 2: retention is a correctness setting.**
> "The job rebuilds from the earliest Kafka offset. Retention is seven days. After day eight, a rebuild runs without the original snapshot, and the category totals come out wrong while the monthly ones still look right. So: compacted topics, durable savepoints, and a way to re-snapshot."

*Shows:* you think about day two.

**Story 3: read the plan, not the comment.**
> "The docs credit a 30-day watermark with preventing lost revenue. The query plan shows no operator that uses it, because a regular join turns it into an ordinary aggregate. A one-second watermark gives identical results. The real consequence is that window state is never cleaned up."

*Shows:* you verify. Tell it with respect for the author; it likely described an earlier query.

## 4. CDC fundamentals

**What is CDC, and why log-based?**
**It captures every committed change from the database's own log.** Compared with polling, it sees deletes and intermediate states and puts little load on the source. Compared with triggers, it adds no work to the write transaction. The costs: it is database-specific, needs elevated rights, and couples you to the source schema.

**What's wrong with writing to the database and Kafka from the application?**
**Dual writes can't be atomic.** If one succeeds and the other fails, they disagree forever. CDC uses the commit log as the single source. If you want business events rather than row changes, use the **outbox pattern**: write the event to an outbox table in the same transaction and let Debezium publish it.

**CDC or outbox?**
CDC exposes table structure; good for analytics and replication. An outbox gives a designed contract; good between services. Many companies use both.

**How do you get history that existed before CDC started?**
**Snapshot, then stream from the snapshot's log position.** Creating the slot first pins that position. For large tables use incremental snapshots: read by key range between a low and high watermark written to the log, and if a streamed change hits the same key in that interval, it wins over the snapshot row.

**How do you handle deletes?**
Four places to check: the event has `before`; Kafka gets a tombstone if topics are compacted; the engine subtracts; the target marks the row deleted. This repo turns tombstones off and uses an explicit `d` plus `is_deleted`.

**Can you get exactly-once end to end?**
**Not as delivery, but yes as effect.** Either use transactions on every hop, or at-least-once with idempotent writes using a stable key and a version. I default to the second.

**Is a CDC pipeline consistent across tables?**
**Eventually, not transactionally.** Tables travel in separate topics, so a payment may show before its rental. Debezium can emit transaction metadata if you must regroup, but it costs latency and complexity. Usually you design for convergence.

## 5. Debezium and Postgres

**What is a replication slot, and what's the risk?**
**A bookmark that makes Postgres keep WAL until it's consumed.** The risk is an abandoned slot filling the production disk. Cap it with `max_slot_wal_keep_size`, alert on retained bytes, and accept a re-snapshot if it's exceeded.

**Why `REPLICA IDENTITY FULL`?**
**So updates and deletes carry the whole old row.** Flink needs it to retract; without it the job fails outright. It costs WAL volume. If the consumer keeps state per key it can live with DEFAULT, for example by reading the topic as upserts.

**What about large values (TOAST)?**
With DEFAULT identity, an unchanged large column isn't in the WAL and Debezium sends the placeholder `__debezium_unavailable_value`. Treating that as real data is a classic bug. FULL avoids it.

**Why is there a heartbeat table?**
**To move the slot when captured tables are quiet but others are busy.** Otherwise the WAL grows though nothing is wrong.

**Connector was down for two days. What happens?**
If the slot kept its WAL, it resumes and catches up. If it was invalidated, changes are lost and you need a new snapshot. *Deletes made during the gap* won't show in a snapshot, so rebuild the target or reconcile.

**Postgres fails over. What happens?**
Historically slots didn't exist on the standby. Postgres 17 can sync them, and Debezium has a matching option. Without it: new slot, incremental snapshot, reconcile.

**How do you scale it?**
**One slot, one task, so split tables over connectors.** Also raise batch and queue size and drop unneeded columns. More tasks do nothing for Postgres.

**How do you add a table to a running pipeline?**
Set its replica identity, add it to the publication and `table.include.list`, then trigger an incremental snapshot of that table alone. The repo's README says to wipe the volumes and start clean, which is fine for a demo only.

**A DBA wants to change a column type. What do you tell them?**
Expand and contract: new column, backfill, move consumers, drop the old one. Put a schema compatibility check in the application's CI, so the break shows in a pull request and not in the connector.

**How would MySQL or Oracle differ?**
MySQL uses the binlog, has no slot, and purges on its own schedule: a slow connector loses its position instead of filling the disk. Its connector also keeps a schema history topic. Oracle uses LogMiner or XStream, with licensing and supplemental logging to plan for.

## 6. Kafka

**How is order guaranteed?**
**Only within a partition.** Key by primary key, so all changes to a row share one. If a primary key value changes, Debezium emits a delete for the old key and a create for the new, possibly on different partitions.

**How many partitions?**
Peak throughput over measured per-consumer throughput, with headroom. Decide early: adding partitions remaps keys and breaks order across the change. The safe way is a new topic and a migration.

**Compaction or retention?**
**Compaction keeps the latest record per key; retention keeps everything for a time.** CDC topics that serve for rebuilds should be compacted, with tombstones so deleted keys go too. Compaction removes history, so keep a separate archive if you need it.

**What does `acks=all` really give you?**
Acknowledgement from all *in-sync* replicas. With `min.insync.replicas=1` that may be only the leader. The durable set is RF 3, min ISR 2, `acks=all`.

**Idempotent producer or transactions?**
Idempotence removes duplicates from *retries within one producer session*. Transactions make writes to several partitions, plus offsets, atomic across restarts. Neither fixes story 1 by itself: a restarted connector is a new session re-reading the source.

**What does exactly-once cost?**
Commit overhead, and latency: `read_committed` consumers wait for the commit, which for a Flink sink means a checkpoint interval. A hanging transaction also blocks readers.

**A consumer group keeps rebalancing. Why?**
Usually processing takes longer than `max.poll.interval.ms`, or members come and go. Shorten the work per poll, use static membership and cooperative or the newer server-side rebalancing. Flink isn't affected: it assigns partitions itself.

**Why KRaft?**
Metadata lives in a Raft log inside Kafka. One system fewer, faster controller failover, more partitions. ZooKeeper is gone in Kafka 4.

**What does Schema Registry compatibility mean?**
BACKWARD: new readers, old data, so upgrade consumers first. FORWARD: old readers, new data, so producers first. FULL: both. In CDC the *producer* changes first, whenever someone runs a DDL, so BACKWARD alone isn't enough: agree on additive, nullable changes, which are FULL.

**How do you handle a poison message?**
Depends on the data. For independent events: dead-letter topic, alert, continue. For CDC feeding totals, skipping a record makes every later total wrong, so stop and alert.

## 7. Flink

**What does Flink add over ClickHouse alone?**
**Joins and aggregates that correct themselves when any input changes.** A renamed category or refunded payment updates existing results.

**Explain retraction.**
An update arrives as `-U` old, `+U` new. A sum subtracts and adds. `MAX` is harder: retracting the maximum means finding the next one, so Flink keeps all values in state.

**How does checkpointing work?**
**Barriers flow through the job, and each operator snapshots state as they pass, so source offsets and state describe the same instant.** On failure both rewind. A checkpoint is automatic recovery; a savepoint is manual and meant for upgrades.

**State exactly-once, output at-least-once: is that a contradiction?**
No. After a rewind, the state is correct, but some output was already sent and is sent again. The sink must be transactional or idempotent.

**When is state TTL dangerous?**
**On a changelog.** When a row expires and is later updated or deleted, its effect can't be undone. Use it only when the business says old rows are immutable.

**Regular, temporal, lookup or interval join?**
Regular: both sides in state; everything updates. Temporal: dimension as of the event's time; history isn't rewritten. Lookup: ask an external database per row; little state, but load, and results depend on timing. Interval: both streams within a time bound; state is cleaned up.

**What is backpressure and how do you find it?**
A slow operator fills buffers upstream until the source slows. In the UI, look for the first operator that is busy while everything before it is backpressured. Causes: a slow sink, skewed keys, heavy state access.

**Hot key?**
Mini-batch and two-phase aggregation, or salt the key and combine. The global Top-N here runs on one subtask, so rank per bucket first.

**What do watermarks do?**
They say "no earlier events expected", letting event-time operators fire and clean up. They only matter if the plan has such an operator. See story 3.

## 8. ClickHouse

**Why ClickHouse?**
Columnar storage, strong compression, vectorised execution and a sparse index: scans and aggregates over billions of rows in well under a second when the sort key fits. Poor at single-row updates, transactions, and many tiny inserts.

**How does MergeTree work?**
**Each insert writes an immutable, sorted part; background merges combine them.** The primary index stores one entry per granule (8,192 rows by default), so it stays in memory and skips blocks. It doesn't find single rows and doesn't enforce uniqueness.

**How do you handle updates and deletes?**
**Insert a new version, and let ReplacingMergeTree keep the newest.** Merge timing isn't guaranteed, so queries need `FINAL` or `argMax`. A delete is a version with `is_deleted = 1`.

**Is `FINAL` slow?**
It merges at query time, so it costs CPU and memory. It's much better than its old reputation. Help it with partition pruning, filters on the sort key, and `do_not_merge_across_partitions_select_final` when a key never changes partition. Here the tables are tiny, so global `final = 1` is sensible.

**Which mistakes break ReplacingMergeTree?**
- Putting a changing column in `ORDER BY`: versions no longer share a key.
- Partitioning by a changing column: versions in different partitions never merge.
- Sharding by anything but the key: versions land on different shards.
- A version that isn't monotonic, such as wall-clock time.

**Replacing, Collapsing or VersionedCollapsing?**
Replacing needs only key and version. Collapsing cancels pairs with `sign` = ±1; aggregates can use `sum(x * sign)` without `FINAL`, but it needs the exact old row and correct order. VersionedCollapsing drops the order requirement.

**How does the Kafka engine work?**
**A Kafka table is a consumer; a materialized view moves each block into storage.** At-least-once: a crash between insert and offset commit repeats a block. Parallelism comes from `kafka_num_consumers`, up to the partition count.

**Kafka engine, Kafka Connect sink or ClickPipes?**
Engine: no extra service, but ingestion load and failures live in the database. Connect sink: separate scaling, dead-letter topic, exactly-once option. ClickPipes: managed, for ClickHouse Cloud.

**What does "too many parts" mean?**
Inserts create parts faster than merges combine them, so ClickHouse slows and then rejects inserts. Batch more (thousands of rows, about one insert per second per table), use async inserts, and don't over-partition.

**How do you choose `ORDER BY`?**
Columns you filter on most, low cardinality first, subject to the dedup key for Replacing. Here the sort key is exactly the row key. For a wide fact table: `(tenant, date, id)`. Alternative access paths come from projections or a second table.

**How do materialized views mislead people?**
They see only the inserted block, not the table. They ignore merges, so a sum fed by a Replacing table counts every version. And in a join, only inserts on the left table trigger them.

**Replication and sharding?**
`ReplicatedMergeTree` with ClickHouse Keeper for replicas; a `Distributed` table over shards. Shard by the dedup key, or something it determines, so versions of a row meet.

## 9. Architect scenarios

Use the same order every time: **clarify, sketch, guarantees, failure, operations, cost.**

**"Design CDC for 200 tables from 10 Postgres databases into ClickHouse."**
1. *Clarify:* change rate, freshness, deletes, PII, who owns the schemas, history or current state.
2. *Sketch:* one connector per database, split by load; topic naming standard; connectors defined in Git.
3. *Default path:* most tables need no Flink. Load raw into ReplacingMergeTree with LSN as the version. Use Flink only for stateful joins with updates.
4. *Guarantees:* at-least-once plus key and version.
5. *Failure:* slot limits, DLQ policy per class of data, re-snapshot by signal.
6. *Operate:* freshness and reconciliation per table, onboarding as self-service with automatic checks for primary key and replica identity.

**"The dashboard is 20 minutes behind."**
Work from the source and find where lag starts: slot bytes, Debezium lag, consumer lag per group, Flink backpressure and checkpoints, ClickHouse consumer errors and parts. Common causes: one huge transaction upstream, a skewed key, a slow sink. Say what you tell users meanwhile.

**"Finance says revenue is wrong."**
See the runbook in [DESIGN.md section 6](DESIGN.md#6-operations). Bound the problem first (which period, since when), find the first layer that disagrees, rebuild beside the old tables, swap. Then add the reconciliation that would have caught it.

**"Change the Flink logic without downtime."**
Compatible change: savepoint and resume. Otherwise blue-green: new job, new topics, new tables, reconcile, swap. SQL changes often break state compatibility, so I plan for blue-green.

**"A customer asks to be erased."**
Delete at the source flows through. Then the leftovers: Kafka history (compaction with tombstones, or per-user encryption keys you can destroy), ClickHouse old parts, checkpoints, backups. Best is not to capture the PII at all.

**"Can you make it cheaper?"**
Ask whether seconds matter. If 5 minutes is fine: drop Flink, load raw tables, use refreshable materialized views. Fewer columns, shorter retention with tiered storage, and mini-batching all help.

**"Why not just use a read replica?"**
A good answer for small data. It stays row-oriented, competes with failover needs, and can't combine sources. I'd start there and move when query time or isolation demands it. *Saying this shows judgement.*

**"Build or buy?"**
Self-run when you have a platform team, many sources, or strict data location rules. Otherwise managed connectors and Kafka. The cost of self-hosting is on-call, not licences.

## 10. Traps

| If you hear or feel like saying | Better |
|---|---|
| "Kafka guarantees order" | Per partition only |
| "We have exactly-once" | Where? Name the hop, and what the sink does |
| "ReplacingMergeTree removes duplicates" | Eventually, per sort key, within a partition and shard |
| "ClickHouse primary key is unique" | It's a sparse sort index |
| "CDC has no impact on the source" | Low, not none: WAL volume, slot retention, snapshot reads |
| "Set a TTL to control state" | Safe only if old rows can't change |
| "Flink commits offsets to Kafka to recover" | It recovers from the checkpoint |
| "The snapshot locks the tables" | Not in Postgres by default; it reads a consistent MVCC snapshot |
| "Add tasks to speed up the connector" | One slot, one task |

If you don't know: "I haven't run that in production. I'd expect X because Y, and I'd check it by Z."

## 11. Numbers to know

| Fact | Value |
|---|---|
| Tables captured / result tables | 7 / 5 |
| Snapshot size | 37,836 rows, 14,596 of them payments |
| Total revenue in the seed data | 61,312.04 |
| Change to ClickHouse | About 6 s, mostly ClickHouse's flush (7.5 s maximum by default) |
| Flink checkpoint | Every 10 s, about 9 MB |
| Connect offset flush | 60 s default: the duplicate window |
| Kafka retention | 7 days default |
| Recovery after TaskManager loss | About 25 s |
| Message amplification | 14,596 inputs, 29,188 outputs for 4 months |

These come from one small test run. Offer them as "in a small test", not as benchmarks.

## 12. Self-test

Answer without looking. If you hesitate, go back to the section.

1. Draw the pipeline, with where each hop stores its position.
2. Why is the slot created before the snapshot?
3. `restart_lsn` or `confirmed_flush_lsn`: which one keeps WAL?
4. Connect is killed. Which events repeat, and why?
5. Why can't ReplacingMergeTree fix those?
6. Name two fixes and the cost of each.
7. What does Flink emit when a payment goes from 10 to 7?
8. Why `debezium-json` instead of `upsert-kafka`?
9. Two versions share a millisecond. Which wins?
10. When is state TTL wrong?
11. Why group by `category_id` and not by name?
12. Which three `ReplacingMergeTree` design mistakes leave duplicates?
13. Flink rebuilds on day 10. What goes wrong?
14. The JobManager dies. What does the dashboard show?
15. First five improvements, in order, with reasons.

<details><summary>Short answers</summary>

1. Slot LSN and `connect_offsets`; Flink checkpoint; consumer group for ClickHouse.
2. It pins the log position, so changes during the snapshot are kept and streamed afterwards.
3. `restart_lsn`.
4. Everything since the last stored source offset, up to about 60 s.
5. It removes repeated rows; the total was already computed wrong.
6. Key plus changelog dedup (state per key); exactly-once source (transaction overhead, `read_committed`).
7. `-U` and `+U` in; for the total, a `d` with the old value and a `c` with the new.
8. ClickHouse's Kafka engine ignores tombstones, so deletes would be lost.
9. The one inserted last, so Kafka order decides.
10. When an expired row can still be updated or deleted.
11. A rename then updates one row instead of deleting and creating under the same sink key in no guaranteed order.
12. A mutable column in `ORDER BY`; a mutable partition key; sharding not by key.
13. The snapshot has expired, so totals for touched keys are far too low, silently.
14. The last values, with no error.
15. Dedup, durable state and HA, reconciliation, slot limit, compacted and replicated topics.

</details>

## 13. Questions to ask them

- What freshness do your users actually need, and who agreed to it?
- How do you find out today that the warehouse disagrees with the source?
- Who approves schema changes on captured tables?
- What happened in your last pipeline incident?
- Do you use ClickHouse for current state, history, or both?

## The evening before

1. Draw the architecture from memory twice.
2. Tell the three stories out loud, each under a minute.
3. Do the self-test.
4. Reread the traps table.
