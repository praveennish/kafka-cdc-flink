# CDC interview prep, built on this repo

Study notes for a CDC architect interview (Kafka, Debezium, ClickHouse, plus Flink), using this pipeline as the worked example.
Nothing outside this folder was changed: gaps in the repo are explained here, not fixed.

**New to CDC? Start with [CDC_COMPLETE_GUIDE.md](../CDC_COMPLETE_GUIDE.md)**: one document in simple language that covers everything. The files below go deeper.

## Read in this order

| # | File | Time | You come away able to |
|---|---|---|---|
| 1 | [ARCHITECTURE.md](ARCHITECTURE.md) | 15 min | Draw the pipeline and state the guarantee on each hop |
| 2 | [COMPONENTS.md](COMPONENTS.md) | 25 min | Explain every config line that matters, with file references |
| 3 | [SEQUENCE_FLOWS.md](SEQUENCE_FLOWS.md) | 15 min | Walk through snapshot, update, crash and recovery |
| 4 | [DESIGN.md](DESIGN.md) | 35 min | Defend the design choices, name the gaps, propose the production version |
| 5 | [INTERVIEW.md](INTERVIEW.md) | 60 min, then repeat | Answer out loud, including the hard follow-ups |
| 6 | [PROPOSAL.md](PROPOSAL.md) | 10 min | Propose CDC beside a Snowflake batch platform, without claiming production experience |

Short on time? Read ARCHITECTURE.md, then DESIGN.md section 3 (gaps), then the first three sections of INTERVIEW.md.

## The five things to remember

1. **CDC turns the database's commit log into a stream.** The hard parts are the first snapshot, duplicates, deletes, schema change and replay, not the happy path.
2. **Every hop here is at-least-once.** The result is right only where the consumer is idempotent.
3. **This repo is idempotent at ClickHouse but not at the Flink source.** One Kafka Connect crash double-counts revenue for good ([DESIGN.md, G1](DESIGN.md#g1-duplicate-events-inflate-revenue)).
4. **Kafka is the replay buffer, so its retention is a correctness setting.** Here it is the 7-day default.
5. **ClickHouse does not update rows.** It appends versions and picks the newest, at merge time or with `FINAL`.

## How far to trust these notes

"**Measured**" means I ran the pipeline and observed it. "**From config**" or "**General knowledge**" means I did not test it here.

The run used this repo's SQL, connector config, DDL and init script unmodified, with these differences:

- Kafka was `apache/kafka:4.3.0` instead of `quay.io/debezium/kafka:3.6`, because quay.io was not reachable. Topics got 1 partition and 7-day retention there; check yours with the commands in DESIGN.md.
- The dashboard and AKHQ containers were not started.
- It was a single small machine and a small dataset, so timings show the shape of the behaviour, not a benchmark.

Diagram sources are in [diagrams/src](diagrams/src); `render.sh` regenerates the PNGs.
