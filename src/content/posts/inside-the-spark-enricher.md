---
title: "Decoupling Payment Enrichment with Kafka and Spark, Part 2: Inside the Spark Enricher"
description: "The Spark half of the POC: which container runs what, how micro-batches work, the broadcast join that labels each payment, what checkpoints protect you from, how to read the Spark UI, and two corrections to things I was told."
pubDatetime: 2026-12-14T09:10:00+05:30
tags:
  - field-notes
  - spark
  - structured-streaming
  - kafka
  - pyspark
  - docker
  - poc
featured: false
draft: false
---

*Field Notes — practical lessons from things I've built, broken, or been asked about.*

> **Kafka + Spark Streaming POC: the series**
>
> 1. [Part 1: The problem, the design, and the Kafka concepts](/posts/decoupling-enrichment-kafka-design)
> 2. **Part 2: Inside the Spark enricher** (you are here)
> 3. [Part 3: What did decoupling cost?](/posts/measuring-the-cost-of-decoupling)

**Previously:** in [Part 1](/posts/decoupling-enrichment-kafka-design) I set up a Kafka topic of banking transactions, a seeded counterparty graph, and a producer that knows the correct `hop_n` for every event it sends. I also ended Part 1 knowing that Spark keeps its *own* bookmark rather than using `__consumer_offsets`. This part opens up the box labelled "Spark hop-enricher" to see how it reads, joins and writes, and what happens when it restarts.

## Spark is a small distributed system, not a library

My first misconception: I thought the `spark-app` container *was* Spark. It's one of three, and the code that does the work runs in a different container from the one that holds the code.

![Spark's four roles across three containers. The driver runs in spark-app, the master in spark-master, and the worker in spark-worker launches the executors that run the tasks.](/posts/inside-the-spark-enricher/p2-spark-roles.png)

| Role | What it does | In my stack |
| --- | --- | --- |
| **Driver** | Runs `hop_enricher.py`, builds the query plan, schedules every micro-batch, serves the UI on `:4040` | `spark-app` |
| **Master** | Cluster manager: knows which workers exist and allocates executors to applications | `spark-master` (`:7077` RPC, `:8081` UI) |
| **Worker** | A long-running agent that owns the machine's cores and memory | `spark-worker` (2 cores, 2 GB) |
| **Executor** | The JVMs that actually run tasks, usually **one task per Kafka partition** | started *inside* `spark-worker` on demand |

This is Spark's **standalone** cluster mode. In production you'd usually use Kubernetes or YARN as the cluster manager, but the four roles stay the same.

![The POC stack running in Docker Desktop: kafka, kafka-ui, kafka-init, spark-master, spark-worker and spark-app.](/posts/inside-the-spark-enricher/docker-desktop-stack.png)

### The `spark-submit` flags that actually matter

```yaml
command:
  - /opt/bitnami/spark/bin/spark-submit
  - --master
  - spark://spark-master:7077
  - --deploy-mode
  - client                       # driver runs in THIS container, so its logs are in `docker compose logs spark-app`
  - --packages
  - org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3   # the Kafka connector, downloaded on first start
  - --conf
  - spark.driver.host=spark-app  # how executors find the driver on the Docker network
  - --conf
  - spark.driver.bindAddress=0.0.0.0
  - --conf
  - spark.sql.shuffle.partitions=4   # the default of 200 is sized for big clusters
  - /app/hop_enricher.py
```

- **`--packages`** downloads the Kafka connector jars from Maven on the first start. Without it, `.format("kafka")` throws a class-not-found error. This download is why the first start takes a minute or more.
- **`spark.driver.host=spark-app`** is the setting that's easiest to get wrong. Executors connect *back* to the driver. If Spark guesses the driver's address and picks `localhost`, each executor tries to connect to itself and fails.

### Two things that broke before anything worked

**1. The image disappeared.** `bitnami/spark:3.5.3` stopped pulling. In late 2025 Bitnami moved most of its free Docker Hub tags into a paid "Bitnami Secure Images" product and republished the old versioned tags under the frozen **`bitnamilegacy`** namespace. Switching to `bitnamilegacy/spark:3.5.3` fixed the pull. That's fine for a POC, but don't use it in production: it no longer receives updates. The long-term fix is the official `apache/spark` image with your own start-up commands.

**2. "Is the processing finished?"** The Spark master UI showed **73 completed applications**, all named `hop-enricher`. Each lasted 6–7 seconds, and a new one was submitted about every 15 seconds. That wasn't 73 successful runs. It was one job crashing and Docker's `restart: on-failure` restarting it 73 times.

The cause was missing volumes. The driver could see `/data/accounts.parquet` and `/checkpoints`, but **the executors run in `spark-worker`, and I hadn't mounted those folders there**. The fix was a few lines of YAML:

```yaml
spark-worker:
  # Executors run here and must be able to read the parquet the driver points
  # at (file:/data/accounts.parquet) and read/write the Structured Streaming
  # checkpoint. Must mirror the mounts on spark-app.
  volumes:
    - ./data:/data:ro
    - ./checkpoints:/checkpoints
```

> **Architect's rule:** the driver's view of the filesystem is not the executors' view. Any path you pass to Spark must exist *wherever the tasks run*. In production that means shared storage such as S3, HDFS or ADLS, not a local folder.

## Structured Streaming in one picture

The idea behind Structured Streaming: **treat the Kafka topic as a table that never stops growing**, and write ordinary DataFrame code against it. Spark runs that code repeatedly on whatever is new. Each run is a **micro-batch**.

![One micro-batch. Spark writes offsets/N, parses and joins the new records to compute hop_n, writes them to the enriched topic, then writes commits/N. Records that arrive mid-batch wait for the next one.](/posts/inside-the-spark-enricher/p2-microbatch.gif)

Each micro-batch follows four steps:

1. **Write `offsets/N`** to the checkpoint: "batch N will process these offset ranges."
2. **Run the plan** on that slice: parse the JSON, join it to the graph, compute `hop_n`.
3. **Write the output** to `banking-transactions-enriched`.
4. **Write `commits/N`**: "batch N is done."

Watch the animation and you'll notice something Part 3 measures for real: **records that arrive while a batch is running wait for the next one**, and every record in a batch leaves at the same moment. So the record that arrived first in a batch waits the longest.

## The code: about 60 lines that do the work

### Read the static side once, and the stream continuously

```python
accounts = spark.read.parquet(ACCOUNTS_PARQUET).select(
    col("account_number").alias("a_account_number"),
    col("hop1"),
    col("hop2"),
)

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", SOURCE_TOPIC)
    .option("startingOffsets", STARTING_OFFSETS)
    .load()
)

parsed = raw.select(
    from_json(col("value").cast("string"), EVENT_SCHEMA).alias("d")
).select("d.*")
```

- `spark.read` is a **batch** read and `spark.readStream` is a **streaming** read. The graph is static; the transactions are not.
- The Kafka source doesn't give you your JSON. It gives you `key`, `value` (raw bytes), `topic`, `partition`, `offset` and `timestamp`, and you decode `value` yourself.
- A streaming query can't infer a schema, because it never sees "all the data". So **`EVENT_SCHEMA` has to be declared up front**. Fields are nullable, so a malformed event produces nulls instead of failing the whole batch.

### Do the enrichment with one join and one CASE expression

```python
enriched = (
    parsed.join(
        broadcast(accounts),
        parsed["origin_bank_account_number"] == accounts["a_account_number"],
        "left",
    )
    .withColumn(
        "hop_n",
        when(array_contains(col("hop1"), col("destination_bank_account_number")), lit(1))
        .when(array_contains(col("hop2"), col("destination_bank_account_number")), lit(2))
        .otherwise(lit(None).cast("integer")),
    )
    .select("origin_bank_account_number", "destination_bank_account_number", "payment", "hop_n")
)
```

Three ideas are combined here:

- **`broadcast(accounts)`** sends a full copy of the small graph to every executor, so the join becomes a local hash lookup instead of a **shuffle**, which would move streaming records across the network. Many streaming enrichment jobs follow this "large stream joined to a small table" pattern, and calling `broadcast()` explicitly is the habit worth forming.
- **A `left` join keeps events with no match.** With an inner join, `unknown_origin` events (the `ZZ…` ones) would be silently dropped. With a left join they survive with null `hop1`/`hop2` and correctly get `hop_n = null`.
- **`when … when … otherwise`** compiles to a SQL `CASE` expression, and the first matching condition wins. `array_contains` on a null array returns null, which counts as "no match", so unknown origins fall through to `otherwise`.

### Write it back to Kafka with a checkpoint

```python
kafka_query = (
    enriched.select(
        col("origin_bank_account_number").cast("string").alias("key"),
        to_json(struct(*enriched.columns)).alias("value"),
    )
    .writeStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("topic", SINK_TOPIC)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .outputMode("append")
    .start()
)
```

Nothing runs until `.start()`. Everything before it only builds a plan.

## Checkpoints: the folder that makes restarts safe

```
/checkpoints/hop-enricher/
├── metadata        the query id: is this the same query as before?
├── offsets/N       "batch N will read these Kafka offset ranges"   (written before processing)
├── commits/N       "batch N finished writing"                       (written after)
├── sources/        source-specific state
└── state/          state for stateful operators (empty here; my join is stateless)
```

![What the checkpoint guarantees when Spark crashes mid-batch. If offsets/N exists without commits/N, Spark reprocesses exactly that range on restart.](/posts/inside-the-spark-enricher/p2-checkpoint-restart.png)

On restart, Spark finds the last batch that has **both** files. If `offsets/N` exists without a matching `commits/N`, the driver crashed partway through, so Spark reprocesses exactly that range. That makes this folder the most important part of the whole job:

- **`startingOffsets` only applies on the first run.** After that the checkpoint decides where to resume. Changing `latest` to `earliest` on an existing checkpoint has no effect.
- **Deleting the Kafka data and keeping the checkpoint breaks things.** `docker compose down -v` wipes the Kafka volume, but `./checkpoints` is a bind mount and survives. The job then asks for offset 500,000 on a topic that starts from 0 again. That's why my `run.ps1 -Action nuke` deletes both.
- **Deleting only the checkpoint is a deliberate reset.** With `STARTING_OFFSETS=latest`, the job skips everything in the backlog. I used this later as a "start clean" option during the latency work.

## Two misconceptions worth correcting

Both of these came up while I was learning, and both turned out to be wrong when I checked them against the documentation and the data. They're common, so they're worth spelling out.

### Misconception 1: "With idempotence on, Spark's Kafka output is exactly-once"

**The Kafka sink is at-least-once.** If a batch is retried after a crash between step 3 (write) and step 4 (commit), Spark writes the same records again, and Kafka keeps both copies. Spark's own Kafka integration guide says Structured Streaming can't prevent these duplicates. Idempotence in the Java producer only deduplicates retries *within one producer session*; it doesn't cover a whole batch being reprocessed.

What to do about it: give each event a stable id (for example `transaction_id`) and make downstream consumers **idempotent**, deduplicating or upserting on that id. Spark's end-to-end exactly-once guarantee applies to sinks that are transactional or idempotent, such as the file sink or Delta Lake, not to Kafka.

### Misconception 2: "The enriched event always has a `hop_n` field"

**Not when it's null.** `to_json` omits null fields by default, so for `null` cases the enriched payload is byte-for-byte identical to the input. I saw it myself: a `ZZ…` transaction looked unchanged on both topics. For downstream teams, that makes it a schema contract problem: a missing `hop_n` has to be interpreted as "unknown". If you'd rather write `"hop_n": null` explicitly, Spark's JSON options have a switch for this (`ignoreNullFields=false`). Check it against your Spark version, or move to a schema-registered format such as Avro, where the field always exists.

## Reading the Spark UI

### The Stages page is a heartbeat, not an error log

![The Spark UI Stages tab showing 33,877 completed stages, alternating between 3-task and 1-task stages, with empty shuffle columns.](/posts/inside-the-spark-enricher/spark-ui-stages.png)

At first glance, **33,877 completed stages** looks alarming. It isn't. That number is what a healthy streaming job looks like after running for days: each micro-batch is a job made of stages, and every one is recorded. The hierarchy is:

```
Application (hop-enricher)
  └─ Job       ≈ one micro-batch
       └─ Stage  a set of tasks that can run in parallel
            └─ Task   usually one Kafka partition
```

The rows come in pairs:

| Stage | Tasks | Duration | Input | What it is |
| --- | --- | --- | --- | --- |
| odd | **3/3** | ~0.5–0.7 s | — | read Kafka, parse, join, `hop_n`: **one task per partition** |
| even | **1/1** | ~80–100 ms | **96.3 KiB** | a small follow-up stage |

**Shuffle Read and Shuffle Write are empty in every row.** That confirms the broadcast join is working: no records are moved between executors.

### A small finding: the static table is re-read on every batch

That **96.3 KiB** input is the same in every batch, which made me suspicious, since new payment data would vary in size. So I regenerated the seed: `accounts.parquet` is **98,310 bytes**, which is **96.0 KiB**. That's almost certainly the graph file being **scanned again for every micro-batch**. In a join between a stream and a static table, Spark re-evaluates the static side's plan on every trigger unless you tell it otherwise.

At 5 events per second that costs about 80–100 ms of work per batch, compared with about 0.5 s for the main stage. Options to remove it:

```python
accounts = spark.read.parquet(ACCOUNTS_PARQUET).select(...).cache()
accounts.count()  # materialise the cache once, before the stream starts
```

You could also build the lookup map yourself inside `foreachBatch`. To confirm, check the **SQL / DataFrame** tab: if a `FileScan parquet` node appears in every batch's plan, that's the cost. I haven't applied this fix yet. It's on the list for Part 3's optimisation discussion.

### The Jobs page timeline

![The Spark UI Jobs tab showing 165.4 hours of uptime, 32,847 jobs, and executors 0 through 11 being added and removed over time.](/posts/inside-the-spark-enricher/spark-ui-jobs.png)

Here the driver had been up for **165.4 hours** and run **32,847 jobs**, while **executors were added and removed many times** (executor 0 through executor 11). That's the driver surviving while the executors underneath it were replaced. Restarting `spark-worker` during the cleanup in Part 3 does exactly this, and so does anything else that takes the worker down while the driver stays up. The streaming query kept the same id the whole time, which is how you tell "executors were replaced" (fine) from "the driver keeps restarting" (the earlier 73-application crash loop).

### Which tab answers which question?

| Question | Tab |
| --- | --- |
| Is the job keeping up? | **Structured Streaming**: input rate vs processing rate |
| How long is each batch, and where does the time go? | **Structured Streaming** → click a batch (`getBatch`, `queryPlanning`, `addBatch`, `walCommit`) |
| Is my join broadcast or shuffled? | **SQL / DataFrame**: look for `BroadcastHashJoin`, and empty shuffle columns in **Stages** |
| Why is it slow or running out of memory? | **Executors**: memory and GC time |
| Is the driver crash-looping? | Master UI `:8081`: a growing list of completed applications |

## What I took away from Part 2

1. **The driver plans; executors run the tasks.** Mount data and checkpoints wherever the executors run.
2. **A micro-batch processes its records together**, so per-record delay depends on batch timing, not just processing speed.
3. **Broadcast the small table, use a left join, and use CASE.** No shuffle, nothing dropped.
4. **Treat the checkpoint folder as the job's source of truth for where to resume.** Never reset Kafka without resetting it too.
5. **The Kafka sink is at-least-once.** Design downstream consumers to be idempotent.
6. **Read the Spark UI before guessing.** The constant 96.3 KiB input pointed straight at an inefficiency.

## Next: Part 3

I've shown that the pipeline is correct. [Part 3](/posts/measuring-the-cost-of-decoupling) answers the question the POC was built for: **how much delay does this enrichment step add to each transaction?** I matched 17 transactions across both topics to the millisecond, saw the delay creep from about 1 second to 2.7 seconds and brought it back down, found a partitioning bug that only measurement exposed, and looked at what changes when `hop_n` feeds a fraud decision with a 20 ms budget: at that point latency is a matter of correctness, and the engine choice matters more than tuning.

> **Kafka + Spark Streaming POC: the series**
>
> 1. [Part 1: The problem, the design, and the Kafka concepts](/posts/decoupling-enrichment-kafka-design)
> 2. **Part 2: Inside the Spark enricher** (you are here)
> 3. [Part 3: What did decoupling cost?](/posts/measuring-the-cost-of-decoupling)

*Sources: [Structured Streaming + Kafka Integration Guide (Apache Spark)](https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html), [Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html), [Is Structured Streaming exactly-once? Well, it depends (Kevin Wallimann)](https://dev.to/kevinwallimann/is-structured-streaming-exactly-once-well-it-depends-noe); the POC code at [github.com/tarun-jethwani/Kafka_transactions_poc](https://github.com/tarun-jethwani/Kafka_transactions_poc).*
