# Design: decisions, gaps, and the production version

1. [Goals](#1-goals-and-non-goals)
2. [Decisions and alternatives](#2-decisions-and-alternatives)
3. [Gaps](#3-gaps-and-how-to-talk-about-them)
4. [Production design](#4-production-design)
5. [Capacity planning](#5-capacity-planning)
6. [Operations](#6-operations)
7. [Reproduce the drills](#7-reproduce-the-drills)

## 1. Goals and non-goals

**Goal:** keep five analytics tables in ClickHouse equal to what the same SQL would return on Postgres, within seconds, including updates and deletes, without querying Postgres.

**Not goals in this repo:** high availability, security, scale, history. It is a well-made single-machine demo. Judging it as a failed production system would be unfair, and interviewers notice that.

## 2. Decisions and alternatives

| Decision | Alternatives | Why this one | When I'd choose differently |
|---|---|---|---|
| **Log-based CDC** | Polling `updated_at`; triggers; dual writes | Sees deletes and every change, low load on the source | No log access: use polling, and accept missed deletes |
| **Debezium + Kafka** | Flink CDC reading Postgres directly | Several consumers share one slot; replay without touching the source | One consumer, small team: Flink CDC removes Kafka and Connect |
| **Flink for joins** | Load raw tables into ClickHouse and join there | Handles retractions properly; reads stay cheap | Small dimensions, or ad-hoc analysis: raw tables plus ClickHouse joins is simpler |
| **Avro + registry on CDC topics** | JSON | Small, typed, compatibility enforced | Quick prototypes |
| **JSON on result topics** | Avro | ClickHouse unpacks one envelope easily | High volume: use Avro or Protobuf |
| **`debezium-json` changelog sink** | `upsert-kafka` | Deletes arrive as explicit events | A consumer that understands tombstones |
| **ClickHouse pulls via Kafka engine** | Kafka Connect sink; Flink JDBC | No extra service | Many tables or strict error handling: the Connect sink isolates failures from the database |
| **ReplacingMergeTree** | CollapsingMergeTree; mutations | Tolerates repeats, needs no previous row | Very high update rate with additive metrics: Collapsing or VersionedCollapsing |
| **`final = 1` globally** | `argMax`; `FINAL` per query | Nobody can forget it | Big tables: choose per query, partition well |

**The question behind the design: why Flink at all?** ClickHouse materialized views only see newly *inserted* rows. They don't re-run when the other side of a join changes, and they don't subtract on an update. This workload has joins, updates and deletes, so it needs an engine with retractions. Without those, Debezium to Kafka to ClickHouse would be enough.

## 3. Gaps, and how to talk about them

Ranked by damage. "Silent" means wrong numbers with no error, which is worse than an outage.

| # | Gap | Effect | Silent? | Tested |
|---|---|---|---|---|
| G1 | No dedup at the Flink source | Revenue inflated after a Connect crash | **Yes** | Yes, and the fix |
| G2 | 7-day retention + rebuild from earliest | Wrong totals after a rebuild | **Yes** | Yes |
| G3 | Checkpoints only in JobManager memory, no HA | Job disappears | Mostly | Yes |
| G4 | `TRUNCATE` not propagated | Downstream keeps deleted data | **Yes** | Yes |
| G5 | No bad-record handling | One message stops a table | No | Yes |
| G6 | No WAL limit on the slot | Can fill the source database's disk | No | Partly |
| G7 | `init.sh` can submit a second job | Two writers on the same topics | **Yes** | Yes |
| G8 | Version = wall-clock time | A stale row can win | **Yes** | No |
| G9 | State never expires | Memory grows until failure | No | Plan only |
| G10 | One broker, RF 1, one partition | No fault tolerance or scale-out | No | Config |
| G11 | No security, PII everywhere | Emails in Kafka, superuser connector | n/a | Config |
| G12 | No monitoring or reconciliation | Nobody notices any of the above | n/a | Config |

### G1. Duplicate events inflate revenue

**Cause.** Connect stores its source offset every 60 s by default. After a hard crash, Debezium resumes from the last stored offset and re-sends what followed. Flink's `payment` table has no primary key, so each repeat counts as a new payment.

**Fix A, consumer side (tested, result matched Postgres exactly):**

```sql
SET 'table.exec.source.cdc-events-duplicate' = 'true';

CREATE TABLE payment (
  payment_id INT,
  ...
  PRIMARY KEY (payment_id) NOT ENFORCED
) ...
```

Flink adds a `ChangelogNormalize` operator that remembers the last row per key and drops repeats. The cost is state for every key. All seven tables need a key; the setting is job-wide.

**Fix B, producer side (not tested):** exactly-once source connectors (KIP-618). Set `exactly.once.source.support=enabled` on the workers. Records and offsets are then committed in one Kafka transaction. Consumers must read with `isolation.level=read_committed`. The 3.7 connector declares support for this.

**What I'd do:** A always, because it also covers replays and other producers. B where volume makes the extra state expensive.

### G2. Kafka retention decides whether a rebuild is correct

**Cause.** The job always starts from the earliest offset with empty state. After 7 days the snapshot records are gone.

**Fix.** Pick one source for rebuilds:
- **Compacted CDC topics** (`cleanup.policy=compact`, tombstones on): the latest row per key is kept indefinitely. *Catch:* replay may then start with an update whose insert was compacted away, so G1's fix A is required.
- **Savepoints** for planned upgrades, so state isn't rebuilt at all.
- **Incremental re-snapshot** by Debezium signal, to refill topics on demand.
- **Tiered storage or a lake (Iceberg)** when full history has value in itself.

### G3. Flink state isn't durable

**Cause.** Nothing sets checkpoint storage, so checkpoints sit in JobManager memory. Externalised checkpoints and HA are off.

**Fix.** Checkpoints and savepoints in object storage, retained on cancel, incremental, on the RocksDB backend; Kubernetes HA; the Flink Kubernetes Operator to upgrade through savepoints. Assign operator UIDs or a compiled plan, or a SQL change may make old state unusable.

### G4. TRUNCATE is dropped

Debezium skips truncates by default (`skipped.operations=t`). **Measured:** after truncating `film_category`, no event was written.

**Fix.** Ban `TRUNCATE` on captured tables through privileges and use `DELETE`. Forwarding the event doesn't help here, because Flink's format doesn't handle it. Reconciliation catches whatever slips through.

### G5. One bad record stops the pipeline

- **ClickHouse (measured):** one non-JSON message in `store-rental-stats` made the consumer retry the same offset repeatedly. *Fix:* `kafka_handle_error_mode='stream'`, which exposes the error and raw message as columns, plus a second view writing them to an errors table.
- **Flink (measured):** an update with a null `before` caused an endless restart loop. *Fix:* prevent it with a check that every captured table has `REPLICA IDENTITY FULL`. Skipping bad CDC events corrupts totals, so for financial data stop and alert rather than skip.

### G6. An abandoned slot can fill the source disk

`max_slot_wal_keep_size` is −1, unlimited (measured). With Connect stopped, one 300,000-row insert into an *uncaptured* table left 18 MB retained.

**Fix.** Set a limit and alert well before it. *Trade-off to say out loud:* past the limit Postgres invalidates the slot and you must re-snapshot. That protects production at the expense of the pipeline, and it's the right order of priorities.

**Failover:** Postgres 17 can sync slots to a standby, and this Debezium version has a `slot.failover` option. Without that, failover loses the slot and can lose changes. The connector's own log also warns that by default "slot recreation is not detected".

### G7. Restarting is not the same as absent

`init.sh` submits a job unless one is `RUNNING`. A job in `RESTARTING` doesn't count. **Measured:** running `init` during a restart loop left **two** `cdc-analytics` jobs. If both recover, they write to the same topics.

**Fix.** Let the Flink Kubernetes Operator own the job, or check for any non-terminal state.

### G8. Wall-clock versions

`updated_at` is Flink's `CURRENT_TIMESTAMP`. If a job moves to a machine whose clock is behind, new results lose to old ones. Millisecond ties already occur.

**Fix.** Use a version from the source. For raw tables, the LSN is ideal. For aggregates over several tables no single LSN exists, so options are: keep clocks tightly synced; carry the maximum source timestamp; or rely on Kafka offset as the version, which ClickHouse exposes as `_offset` and which is monotonic per key while the partition count is fixed.

### G9. State grows forever

The README suggests `table.exec.state.ttl`. **Be careful:** TTL on a join or aggregate over a changelog makes results wrong. If a payment's state expires and it is refunded later, there is nothing to subtract.

Better:
- RocksDB, so size is bounded by disk and not heap.
- Fewer columns early, and small dimensions on the build side.
- Temporal joins when the business wants the value *as of the event*. That's a different answer from today's: a renamed category would no longer rewrite history.
- TTL only when a rule says rows older than N can't change.

Also enable mini-batching. **Measured:** 14,596 payments produced 29,188 messages in `revenue-monthly` for just 4 months, because each input row emits a retraction and a new row.

### G10 to G12

- **Kafka:** 3 brokers across zones, RF 3, `min.insync.replicas=2`, `acks=all`. Disable topic auto-creation. Choose partition counts up front, because adding partitions later changes which partition a key maps to and breaks per-key order.
- **Security:** TLS and SASL, ACLs per service, a dedicated `REPLICATION` user instead of the superuser, secrets from a vault. Every column of `customer` is captured, email included, though Flink reads three. Use `column.include.list`, or mask with `column.mask.hash...`. Compaction with tombstones also makes erasure requests feasible.
- **Monitoring and reconciliation:** see section 6.

## 4. Production design

![Target](diagrams/04-target-architecture.png)

If you can only do five things, in this order:

1. Primary keys and changelog dedup in Flink (G1)
2. Durable checkpoints and JobManager HA (G3)
3. Reconciliation and freshness alerts (G12). *Do this early: it shows whether everything else works*
4. Slot limit and lag alert (G6)
5. Compacted CDC topics with RF 3 (G2, G10)

**Rollout without a gap:** build v2 beside v1 (new job, new result topics, new tables), let it catch up, reconcile both against Postgres, swap with `EXCHANGE TABLES`, keep v1 for rollback.

## 5. Capacity planning

Bring a method, not memorised numbers. Example inputs: 2,000 changes/s average, 10,000/s peak, 1 KB per Avro event.

| Resource | Estimate | Result |
|---|---|---|
| Kafka ingress, peak | 10,000 × 1 KB | 10 MB/s, 30 MB/s written with RF 3 |
| Kafka storage, 7 days | 2,000 × 1 KB × 604,800 s × 3 | about 3.6 TB |
| Partitions | Peak ÷ measured rate per consumer, × 2 headroom | At 2,000/s per consumer: 10 |
| WAL during a 4 h outage | WAL rate × 14,400 s | At 5 MB/s: 72 GB. That sets `max_slot_wal_keep_size` |
| Initial snapshot | Rows ÷ measured rate | 500 M at 20,000/s: about 7 h, so go incremental |
| Flink state | Keys × row size × joins holding them | Drives disk, and restore time |

**The usual first bottleneck is Debezium**, because one slot means one task. Split tables across connectors, putting tables that are used together in the same one.

## 6. Operations

| Watch | Signal | Alert when |
|---|---|---|
| Source | WAL retained by slot | Over 50% of the limit |
| Capture | Debezium `MilliSecondsBehindSource`; task state | Over 60 s, or `FAILED` |
| Kafka | Consumer lag; under-replicated partitions | Lag rising 10 min; any |
| Flink | Checkpoint age and duration; restarts; backpressure | No checkpoint in 5 min |
| ClickHouse | Parts per partition; `system.kafka_consumers` exceptions | Any exception |
| **End to end** | Heartbeat row: written in Postgres, read in ClickHouse | Above the freshness SLO |
| **Correctness** | Count and sum per closed day, both sides | Any difference |

`updated_at` staleness, which the dashboard shows, can't separate "no new data" from "broken". An end-to-end heartbeat can.

**Runbook: revenue doesn't match Postgres**

1. Is it lag? Compare only rows older than 10 minutes.
2. Which layer? Count distinct `payment_id` in the CDC topic. More messages than expected for a key points to G1.
3. If Kafka is right, Flink is wrong: check restarts, TTL, a second job.
4. If the result topic is right, ClickHouse is wrong: consumer errors, a query without `FINAL`.
5. Repair by rebuilding into new tables, then swap.

## 7. Reproduce the drills

Run the project as its README describes, then from the repo root:

```bash
set -a; source .env; set +a
pg() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tA -c "$1"; }
ch() { docker compose exec -T clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" -q "$1"; }
```

**Reconcile.** Run before and after each drill:

```bash
pg "select count(*), sum(amount) from payment"; ch "select sum(payment_count), sum(revenue) from revenue_monthly"
```

**G1, duplicates.** Works when the crash comes before the next 60 s offset flush, so retry if needed:

```bash
for i in 1 2 3 4 5; do pg "insert into payment(customer_id,staff_id,rental_id,amount,payment_date) values (2,1,2,10.00,now())"; done; sleep 3; docker compose kill -s KILL connect; docker compose start connect
```

**See old versions and delete markers:**

```bash
ch "select * from revenue_monthly order by revenue_month, updated_at settings final = 0"
```

**G3, JobManager loss.** Then check the Flink UI, which shows no jobs, and re-run `docker compose up -d init`:

```bash
docker compose kill -s KILL flink-jobmanager; docker compose start flink-jobmanager
```

**G6, slot lag:**

```bash
pg "select slot_name, active, wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) from pg_replication_slots"
```

**Topic settings:**

```bash
docker compose exec kafka bin/kafka-configs.sh --bootstrap-server kafka:9092 --describe --all --topic dvdrental.public.payment
```

Reset with `docker compose --profile "*" down -v`, which deletes all the pipeline's data.
