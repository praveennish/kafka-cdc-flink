# Sequence flows

## 1. Startup and first snapshot

![Startup and snapshot](diagrams/05-seq-bootstrap-snapshot.png)

**The key idea** is steps 3 to 7. The slot is created *first*, and the snapshot reads the database exactly as it was at that point. Streaming then starts from the same point, so nothing is missed and nothing overlaps.

**Crash during the snapshot?** The initial snapshot isn't resumable. It starts again, and the rows already sent are sent twice. For big tables use *incremental* snapshots, which work in chunks by primary key, run alongside streaming, and resume.

**Measured:** 37,836 rows in about 4.5 s, and the whole stack was ready in about a minute.

## 2. An update, end to end

![An update](diagrams/06-seq-update.png)

An insert is the same without the retraction. A delete sends `op=d` with only `before`, and Flink subtracts it. When the last row of a group goes, Flink sends only a `d` and the key disappears from ClickHouse.

**Measured detail:** the `d` and `c` of one change often carry the *same* millisecond in `updated_at`. ReplacingMergeTree then keeps the row inserted last, so correctness rests on Kafka order, not on the timestamp alone.

## 3. Kafka Connect crashes: duplicates

![Duplicate events after a crash](diagrams/07-seq-duplicate.png)

| Step (measured) | Postgres | ClickHouse |
|---|---|---|
| Before | 14,601 / 61,317.04 | 14,601 / 61,317.04 |
| After 5 inserts of 10.00 | 14,606 / 61,367.04 | 14,606 / 61,367.04 |
| After killing and restarting Connect | 14,606 / 61,367.04 | **14,611 / 61,417.04** |

All five inserts were for customer 2, who then showed as the **top spender** with 223.74. The true figure is 173.74, and the real leader has 211.55.

ReplacingMergeTree can't help: it removes repeated *result* rows, but Flink computed a wrong total and sent it once.

## 4. Flink failure and recovery

![Flink recovery](diagrams/08-seq-flink-recovery.png)

**TaskManager lost (measured):** the job restored from checkpoint, and a payment inserted during the outage showed up about 25 s later. No extra error.

**JobManager lost (measured):** the job list came back empty. Nothing resubmitted it, while ClickHouse would keep serving the last values with no sign of a problem. Re-running `init` rebuilt everything from Kafka in under 30 s.

**JobManager lost after the snapshot has expired from Kafka (measured, by deleting those records):**

| Table | Payments | Revenue |
|---|---|---|
| Postgres (truth) | 14,608 | 61,375.04 |
| `revenue_monthly` | 14,613 | 61,425.04 |
| `revenue_by_category` | 12,014 | 51,213.98 |

Only the keys that got new events were overwritten, with tiny totals. The others kept old values. No error was raised anywhere.
