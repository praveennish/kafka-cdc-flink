# Proposal: near-real-time user analytics with CDC

**Status: a proposal, not a running system.** Nothing here has been built. The pipeline in this repo is a reference I studied, and its failure behaviour shaped the design.

![Two paths](diagrams/09-proposal-two-paths.png)

Teal is proposed. Grey already exists in a typical batch platform.

## The problem

The batch path (S3, Step Functions, Snowflake) is right for reporting and ML: complete, reconciled, not urgent. It is too slow for analysts who ask *"what has this user done recently, and is it unusual?"*

| | Batch path (keep) | CDC path (add) |
|---|---|---|
| Stack | S3, Step Functions, Snowflake | Debezium, Kafka, ClickHouse |
| Ready in | Minutes to a day, including reconciliation | Seconds (target, to be agreed) |
| Used for | Reporting, finance, ML training | User history, transaction pattern analysis |
| Query shape | Large scans and joins | Many quick lookups by user |
| Data status | **Complete, the source of truth** | **Fresh, provisional** |

**Out of scope:** approving or declining transactions. That belongs to the transactional system. This path is for analysis only.

## Design choices

| Choice | Why |
|---|---|
| Add a path; don't replace Snowflake | The slow path also buys completeness and reconciliation |
| Log-based CDC | Sees updates and deletes, with little load on the source |
| No Flink at first | User history needs rows, not joins. One less system to run |
| ClickHouse sorted by user | A lookup reads only that user's rows |
| Log position (LSN) as row version | Replayed or duplicate events become harmless |
| Backfill older history from S3 | CDC only sees changes from its start, plus its snapshot |

## Table sketch (not tested)

```sql
CREATE TABLE user_transactions (
    user_id UInt64, txn_time DateTime64(3), txn_id UInt64,
    amount Decimal(18, 2), status LowCardinality(String),
    lsn UInt64, is_deleted UInt8
)
ENGINE = ReplacingMergeTree(lsn, is_deleted)
PARTITION BY toYYYYMM(txn_time)
ORDER BY (user_id, txn_time, txn_id);
```

- `user_id`, `txn_time` and `txn_id` must never change, or old and new versions stop matching.
- Query with `FINAL`. Filtering on `user_id` keeps that cheap.
- This shows the **latest state** of each transaction. To analyse status changes, also keep an append-only table of every change.
- Load the S3 backfill with `lsn = 0`, so any CDC version wins. Rows deleted at the source before CDC started may still be in old files, so reconcile after the backfill.
- Don't build running totals with plain materialized views: an updated transaction would count twice.

**How this differs from the repo:** the repo keeps five aggregates computed by Flink, so a duplicate event corrupts a total ([G1](DESIGN.md#g1-duplicate-events-inflate-revenue)). Here each row has a key and a version, so the same duplicate is simply replaced.

## Sources without a change log

CDC covers only sources that expose one. The others stay on the batch path, loading deltas where possible.

| Source | Delta method | Sees deletes? |
|---|---|---|
| Relational databases, MongoDB, DynamoDB | Change log or change stream | Yes |
| Database without log access | `updated_at` or increasing id | No, unless soft-deleted |
| SFTP, files | Track new files; compare full dumps | Only with full dumps |

## Rollout

| Phase | Work | Continue only if |
|---|---|---|
| 1. Prove the need | Agree freshness with analysts; measure where batch time goes | Batch can't reach the target more cheaply |
| 2. Pilot | One Postgres table into ClickHouse, no Flink | Daily counts and sums match the source |
| 3. Break it | Kill the connector, replay events, change a schema | Numbers still match |
| 4. Expand | More tables, monitoring, on-call owner. Flink only if joins or live sequence detection need it | An owner exists |

**Stop if** users are happy with the current freshness, or if a faster batch path is enough.

## Risks

| Risk | Mitigation |
|---|---|
| Wrong numbers with no error | Reconcile every day from day one |
| Replication slot fills the source disk | Set `max_slot_wal_keep_size`, alert well before it |
| Snapshot load on the source | Incremental snapshot, off-peak |
| Two systems disagree | Snowflake wins. Label ClickHouse data "as of" a time |
| Schema change breaks the pipeline | Compatibility check in the application's CI |
| Personal data spreads | Capture only needed columns, mask the rest |
| Another platform to run | Name the owner before phase 4 |

## How to present it

**Opening.** Fill in your own number, and only if it's true and you may share it:

> "Our batch path takes [your number], including reconciliation. That suits reporting and ML, but not analysts who need a user's recent activity. I haven't run CDC in production, but I've designed how I'd add it: Debezium into Kafka into ClickHouse, alongside Snowflake. I studied an open-source pipeline to learn how it fails, and that shaped the design."

**"Have you run this in production?"**
> "No. My production experience is with batch ingestion. The first risks I'd test are duplicates after a connector crash, and slots filling the source disk."

**"What worries you most?"**
> "Wrong numbers with no error. So every row carries its log position as the version, and we reconcile daily from day one."

**"Why not just make Snowflake faster?"**
> "I'd look at that first. Deltas would shorten extraction and loading, but not reconciliation or waiting for files."

**"Why not one system for both?"**
> "At small scale, I would. Two make sense when live lookups need speed and concurrency, and finance needs governance and reconciled numbers. The price is a second copy and a reconciliation job."

**"How long would it take?"**
> "It depends on source access, security review and who will run it. The pilot gives us the basis for an estimate."

**Before you say "I reproduced this"**, run the duplicate crash (G1) and slot lag (G6) drills in [DESIGN.md section 7](DESIGN.md#7-reproduce-the-drills).
