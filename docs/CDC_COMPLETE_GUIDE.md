# The complete guide to this project

**One document, simple words, start to finish.** You don't need to know Kafka, Debezium, Flink or ClickHouse before reading. Allow about an hour.

- [Part 1: The idea](#part-1-the-idea)
- [Part 2: The end-to-end flow](#part-2-the-end-to-end-flow)
- [Part 3: The code](#part-3-the-code)
- [Part 4: Design choices](#part-4-design-choices)
- [Part 5: What can go wrong](#part-5-what-can-go-wrong)
- [Part 6: Interview questions and answers](#part-6-interview-questions-and-answers)
- [Part 7: Word list and quick revision](#part-7-word-list-and-quick-revision)

---

# Part 1: The idea

## The problem

Imagine a DVD rental shop. Every rental and payment is saved in a **Postgres** database.

The manager wants a live screen: revenue this month, top customers, best film categories.

You could run big report queries on the shop's database, but:

- they slow down the database the shop needs to serve customers
- running them every few seconds is expensive

So we **copy the data to another database made for reports**, and keep that copy up to date.

## How do we keep the copy up to date?

| Way | Problem |
|---|---|
| Copy everything every night | The report is up to a day old |
| Ask every minute "what changed?" | Misses deleted rows, and changes that happen between two checks |
| **Listen to every change as it happens** | More to set up, but fast and complete |

The third way is **CDC: Change Data Capture**.

## How can we "listen" to a database?

Every serious database writes each change into a **log file** before anything else. It's like a diary, and the database uses it to recover after a crash. In Postgres it is called the **WAL** (write-ahead log).

CDC simply **reads that diary**. The shop's application doesn't change at all.

## The whole project in one picture

![Big picture](interview-prep/diagrams/guide-1-big-picture.png)

| Tool | Think of it as | Its job |
|---|---|---|
| **Postgres** | The shop's notebook | Stores the real data |
| **Debezium** | A reporter | Reads the diary, turns each change into a message |
| **Kafka** | A notice board | Keeps messages in order until everyone has read them |
| **Flink** | An accountant | Joins data and keeps totals correct |
| **ClickHouse** | A fast library | Answers report questions quickly |
| **Dashboard** | The screen | Shows charts, refreshes every 2 seconds |

There is one helper too: the **Schema Registry**. It stores the *shape* of the messages (which columns, which types), so sender and reader agree.

---

# Part 2: The end-to-end flow

## First day: copy what is already there

When the project starts, the shop already has old data. CDC only sees *new* changes, so the old rows must be copied once. This is the **snapshot**.

But what if someone makes a payment *while* we are copying? The answer is to place a bookmark first:

![Snapshot then stream](interview-prep/diagrams/guide-2-snapshot.png)

The bookmark is a Postgres feature called a **replication slot**. Postgres promises not to delete any diary page after the bookmark until we have read it.

## Every day after: follow one payment

Let's follow one new payment of 5.00 by customer Mary.

| Step | Where | What happens |
|---|---|---|
| 1 | Postgres | The row is saved, and written in the diary |
| 2 | Debezium | Reads the diary and creates a message: "new payment, 5.00" |
| 3 | Kafka | Stores it in the topic `dvdrental.public.payment` |
| 4 | Flink | Finds Mary's name, adds 5.00 to her total and to the month's total |
| 5 | Kafka | Stores the new totals in result topics, such as `revenue-monthly` |
| 6 | ClickHouse | Loads the new totals into its tables |
| 7 | Dashboard | Shows them at the next refresh |

In a small test this took **about 6 seconds**. Most of that was ClickHouse waiting to collect a batch, not Flink.

## What does a message look like?

Someone corrects a payment from 10 to 7 (simplified):

```json
{
  "op": "u",
  "before": { "payment_id": 501, "amount": 10 },
  "after":  { "payment_id": 501, "amount": 7 }
}
```

| `op` | Meaning | `before` | `after` |
|---|---|---|---|
| `r` | Read during the snapshot | empty | row |
| `c` | Created | empty | row |
| `u` | Updated | old row | new row |
| `d` | Deleted | old row | empty |

## How does Flink keep the total right?

If Flink only added new values, the total would be wrong. It must first **take back** the old value. This is called a **retraction**.

![Retraction](interview-prep/diagrams/guide-3-retraction.png)

That is why the message must contain `before`. If a payment is deleted, Flink takes back the old value and adds nothing.

## How does ClickHouse update a row?

It mostly doesn't. Changing rows in place is slow for ClickHouse, so we **add a newer row** and tell it to keep only the newest one.

![ClickHouse keeps the newest](interview-prep/diagrams/guide-4-clickhouse.png)

- The table type that does this is **ReplacingMergeTree**.
- Old rows are cleaned up later, in the background.
- Until then, the word `FINAL` in a query means "show me only the newest rows". This project switches it on for every query.

---

# Part 3: The code

There is very little code here. Most of it is SQL and configuration.

![Files](interview-prep/diagrams/guide-6-files.png)

## `docker-compose.yml`: starts everything

Docker runs each tool in its own box (container). This file lists them all. One setting to remember:

```
wal_level=logical
```

It tells Postgres to write enough detail in its diary for CDC to work.

## `postgres/init/01-restore-dvdrental.sh`: prepares the source

It does four things:

1. Loads the sample DVD rental data.
2. Creates a **publication**, the list of tables whose changes may be read.
3. Sets `REPLICA IDENTITY FULL` on the seven captured tables. This means "write the whole old row in the diary", which gives us `before`.
4. Creates a small **heartbeat** table. Debezium updates it every 10 seconds, so the bookmark keeps moving even when the shop is quiet.

## `debezium/postgres-connector.json`: what to capture

```json
"table.include.list": "public.customer,public.payment,public.rental,...",
"slot.name": "dbz_${POSTGRES_DB}_slot",
"plugin.name": "pgoutput"
```

In words: which tables, the bookmark's name, and which Postgres reader to use (`pgoutput` is built in).

## `flink/sql/pipeline.sql`: the brain

It has three sections.

**Section 1: read from Kafka.** Each Kafka topic is described as a table:

```sql
CREATE TABLE customer (
  customer_id INT,
  first_name  STRING,
  last_name   STRING,
  PRIMARY KEY (customer_id) NOT ENFORCED
) WITH ('topic' = '${POSTGRES_DB}.public.customer', ...)
```

**Section 2: where results go.** Five result topics, described the same way.

**Section 3: the calculations.** This one is revenue per month:

```sql
INSERT INTO revenue_monthly
SELECT
  DATE_FORMAT(payment_date, 'yyyy-MM')  AS revenue_month,
  COUNT(*)                              AS payment_count,
  CAST(SUM(amount) AS DECIMAL(12, 2))   AS revenue,
  CURRENT_TIMESTAMP                     AS updated_at
FROM payment
GROUP BY DATE_FORMAT(payment_date, 'yyyy-MM');
```

It looks like normal SQL. The difference is that **it never finishes**: whenever a payment changes, the answer is updated.

The five results:

| Result | Question it answers | Tables joined |
|---|---|---|
| `enriched_payments` | How much did each customer pay, per minute? | payment, customer |
| `revenue_monthly` | Revenue per month? | payment |
| `revenue_by_category` | Which film category earns most? | payment, rental, inventory, film_category, category |
| `top_customers` | Who are the top 20 spenders? | payment, customer |
| `store_rental_stats` | How many rentals come back late, per store? | rental, inventory, film |

Why five tables for category? A payment doesn't know its category. We follow the links: payment → rental → inventory (the disc) → film's category → category name.

## `clickhouse/init.sql`: loads and stores results

Each result needs three pieces:

| Piece | Think of it as |
|---|---|
| **Kafka engine table** | A pipe connected to Kafka |
| **Materialized view** | A worker who takes each message from the pipe and puts it on the shelf |
| **ReplacingMergeTree table** | The shelf |

```sql
ENGINE = ReplacingMergeTree(updated_at, is_deleted)
ORDER BY revenue_month
```

In words: rows with the same `revenue_month` are the same thing. Keep the one with the latest `updated_at`. If that one is marked deleted, hide it.

## `scripts/init.sh`: the setup helper

It runs once: creates the ClickHouse tables, starts the Debezium connector, submits the Flink job, then stops.

## `scripts/generate-load.sh` and `dashboard/app.py`

The first is optional and acts like shop customers: it adds, changes and deletes its own rows. The second is a small web app that asks ClickHouse for the numbers.

## Run it yourself

```bash
cp .env.example .env
```

```bash
docker compose up -d --build
```

```bash
docker compose --profile load up -d generator
```

Then open http://localhost:5050 and watch the numbers move.

---

# Part 4: Design choices

For each choice: what we picked, why, and what else was possible.

| Choice | Why | Other option |
|---|---|---|
| Read the database log | Sees every change, including deletes, with little load | Ask with queries: simpler, but misses deletes |
| Put Kafka in the middle | If a reader is down, messages wait. Many readers can share them | Connect directly: fewer tools, but tightly tied together |
| Use Flink for calculations | It corrects old results when data changes | Let ClickHouse calculate: simpler, good when there are few joins |
| ClickHouse for reports | Stores data by column, so totals are very fast | Snowflake for heavy reporting; Postgres itself for small data |
| Add new rows instead of updating | This is what ClickHouse is good at | Update in place: slow there |
| Avro + Schema Registry | Small messages, and both sides agree on the shape | JSON: easy to read, but bigger and no checking |

**Why is ClickHouse fast?** Postgres stores a row together: *id, name, amount*. ClickHouse stores a column together: *all amounts*. To add up amounts it reads only the amounts.

**Do we always need Flink?** No. If you only want to copy tables, Debezium → Kafka → ClickHouse is enough. Flink is worth it when you need joins and totals that must stay correct after changes.

---

# Part 5: What can go wrong

This project is a good **learning demo**, not a production system. Knowing the difference is what impresses interviewers. I saw the problems below while testing the pipeline, except two: I saw the Postgres log start to pile up but did not fill a disk, and I did not test losing the Kafka server.

## The most important one: the same message twice

Debezium saves its place only now and then (every 60 seconds by default). If it crashes in between, it goes back and sends some messages **again**.

![Crash and duplicates](interview-prep/diagrams/guide-5-crash.png)

In the test, five payments of 10 were counted twice. Revenue was too high by 50, permanently, and with **no error message**.

**Why it happens here:** in `pipeline.sql`, the `payment` table has no id column and no primary key. Flink can't tell a repeat from a new payment.

**The fix (tested):** add `payment_id` as the primary key and switch on Flink's duplicate check, `table.exec.source.cdc-events-duplicate`.

**The lesson:** messages can arrive more than once, so *receiving the same message twice must not change the answer*. This is called being **idempotent**.

## Other problems

| Problem | In simple words | Fix |
|---|---|---|
| Kafka deletes messages after 7 days | If Flink must start again on day 10, the old data is gone and totals are wrong | Keep the latest message for every key ("compaction") |
| Flink's memory isn't saved safely | If its main process dies, the job disappears | Save its state to storage such as S3 |
| One broken message | ClickHouse gets stuck on it and retries forever | Send bad messages to a separate table, and alert |
| `TRUNCATE` is ignored | Emptying a table in Postgres isn't copied | Don't allow `TRUNCATE`; compare both sides daily |
| Reader is down for long | Postgres keeps all diary pages, and its disk can fill up | Set a limit and an alert |
| Only one Kafka server | If its disk is lost, the messages are lost | Use three servers with three copies |

## If I built it for production

In this order: stop duplicates → save Flink's state safely → **compare Postgres and ClickHouse every day** → alert on delays and disk → three Kafka servers.

---

# Part 6: Interview questions and answers

Answers are short, so you can say them out loud. Practise until you don't need to read them.

## Start here

**1. Explain this project in 30 seconds.**
> "It copies changes from Postgres to ClickHouse within seconds. Debezium reads the database log and sends each change to Kafka. Flink joins the data and keeps totals correct, even after updates and deletes. ClickHouse stores the results for a dashboard."

**2. Did you build it?**
> "No, it's an open-source project I studied. I learned how it works, where it can fail, and what I'd change for production."

Always say this honestly. Say "I tested the failures" only after you have run them yourself; the commands are in [DESIGN.md, section 7](interview-prep/DESIGN.md#7-reproduce-the-drills).

## CDC basics

**3. What is CDC?**
Capturing every insert, update and delete from a database and sending it to other systems. The best way is reading the database's log.

**4. Why not just query for changed rows every minute?**
It misses deleted rows, misses changes between two checks, and adds load. It's still fine for simple cases without deletes.

**5. What is a snapshot, and why is it needed?**
A one-time copy of the existing rows. The log only holds recent changes, so old rows must be copied first.

**6. What if data changes during the snapshot?**
The bookmark is placed before the copy starts. Changes made meanwhile wait in the log and are read afterwards.

**7. Can every source use CDC?**
No. It needs a change log, or a change feed like DynamoDB Streams. For SFTP files we track which files are new. For a database without log access we query by an updated time or an increasing id.

## Postgres and Debezium

**8. What is the WAL?**
Postgres's diary of changes. It is written before the data files, so Postgres can recover after a crash. CDC reads it.

**9. What is a replication slot, and what is the danger?**
A bookmark showing how far we have read. Postgres keeps everything after it. If the reader stops for a long time, those files grow and can fill the disk, so set a limit and an alert.

**10. Why `REPLICA IDENTITY FULL`?**
So the log contains the whole old row. Flink needs the old value to subtract it. The cost is a bigger log.

**11. What does Kafka Connect do?**
It runs connectors such as Debezium, restarts them, and remembers their position. We write configuration, not code.

**12. What happens if a column is added?**
Debezium notices and registers a new version of the shape. A new optional column is safe: in the test, the job kept running and ignored it. Renaming or removing a column that Flink uses is not safe.

## Kafka

**13. What are a topic, a partition and an offset?**
A topic is a named list of messages. A partition is a piece of that list, so work can be shared. An offset is a message's position in its partition.

**14. Does Kafka keep messages in order?**
Only inside one partition. We use the row's id as the key, so all changes to one row go to the same partition and stay in order.

**15. What happens if ClickHouse is down for an hour?**
Messages wait in Kafka. When it returns, it continues from its last offset. This is the main reason for having Kafka in the middle.

**16. What are the delivery types?**
*At most once:* may lose messages. *At least once:* may repeat messages. *Exactly once:* no loss and no repeats, but harder and slower. This project is at least once between systems.

**17. Retention or compaction?**
Retention deletes old messages after some time. Compaction keeps the latest message for every key.

## Flink

**18. Why use Flink?**
For live joins and totals that stay correct when old data changes.

**19. What is state?**
What Flink remembers, such as current totals and the rows needed for joins. It grows with the data.

**20. What is a checkpoint?**
A regular save point, like in a game. Here it is every 10 seconds. After a failure, Flink returns to the last one and continues.

**21. What is a retraction?**
Taking back an old result before adding the new one. If 10 becomes 7: subtract 10, add 7.

**22. Payment arrives before its customer. What happens?**
Flink keeps the payment in state. When the customer arrives, it joins them and sends the result.

## ClickHouse

**23. Why ClickHouse and not Postgres for reports?**
It stores data by column and compresses it well, so totals over many rows are very fast. Postgres is better for small, frequent changes to single rows.

**24. How do updates work?**
We insert a newer version of the row. ReplacingMergeTree keeps the newest one per key.

**25. Can you see duplicates in ReplacingMergeTree?**
Yes, until the background cleanup runs. Use `FINAL` to see only the newest rows.

**26. What does `ORDER BY` do in a ClickHouse table?**
It decides how data is sorted on disk, so filters on those columns are fast. In ReplacingMergeTree it also decides which rows count as "the same".

**27. ClickHouse or Snowflake?**
ClickHouse suits fresh data and many quick lookups. Snowflake suits large, reconciled reporting and ML, where waiting is fine. Many companies can use both.

## Thinking questions

**28. How do you stop duplicates?**
Give every row a key and a version. Use the key to recognise repeats, and the version to keep the newest. Then a repeated message changes nothing.

**29. The dashboard number is wrong. What do you do?**
Go step by step from the source. Is it only late? Is Kafka's data right? Is Flink's result right? Is ClickHouse's? The first place that is wrong is where the problem is. Then fix it, rebuild, and add a daily check.

**30. The dashboard is 20 minutes behind. Where do you look?**
Check the waiting work at each step: Debezium's delay, unread Kafka messages, Flink's slow step, ClickHouse's loading errors.

**31. What would you improve first here?**
Duplicates, because they give wrong numbers silently. Then saving Flink's state safely, then a daily comparison with Postgres.

**32. When would you NOT use this design?**
When data is small, or an hourly copy is good enough. This has many moving parts, and someone must look after them.

## Mistakes to avoid

| Don't say | Say |
|---|---|
| "Kafka keeps everything in order" | "In order inside a partition" |
| "We have exactly-once" | "At least once, made safe with keys and versions" |
| "ReplacingMergeTree never shows duplicates" | "It removes them later; `FINAL` hides them now" |
| "CDC has no effect on the database" | "A small effect, plus disk risk if the reader stops" |

If you don't know: *"I haven't used that yet. My guess is X, and I'd check it by doing Y."*

---

# Part 7: Word list and quick revision

| Word | Simple meaning |
|---|---|
| **CDC** | Sending every database change to other systems |
| **WAL** | Postgres's diary of changes |
| **LSN** | A page number in that diary |
| **Replication slot** | A bookmark in the diary |
| **Publication** | The list of tables we may listen to |
| **Snapshot** | The first full copy |
| **Topic / partition / offset** | List of messages / piece of it / position in it |
| **Schema** | The shape of data: columns and types |
| **State** | What Flink remembers |
| **Checkpoint** | Flink's save point |
| **Retraction** | Taking back an old result |
| **Idempotent** | Doing it twice gives the same answer as once |
| **OLTP / OLAP** | Database for daily work / database for reports |
| **Reconciliation** | Comparing two systems to prove they match |

## The project in ten lines

1. Postgres saves a change and writes it in its log.
2. Debezium reads the log from a bookmark.
3. The first time, it copies all existing rows.
4. Each change becomes a message with `before` and `after`.
5. Kafka keeps the messages, in order for each row.
6. Flink joins them and updates totals: take back the old, add the new.
7. New totals go to Kafka again.
8. ClickHouse loads them and keeps the newest row.
9. The dashboard reads ClickHouse.
10. Messages can repeat, so every step must handle repeats. Here, Flink's `payment` table doesn't.

## Ready for more depth?

- [ARCHITECTURE.md](interview-prep/ARCHITECTURE.md): guarantees at each step
- [DESIGN.md](interview-prep/DESIGN.md): all gaps, production design, sizing
- [INTERVIEW.md](interview-prep/INTERVIEW.md): architect-level questions
- [PROPOSAL.md](interview-prep/PROPOSAL.md): proposing CDC beside Snowflake
