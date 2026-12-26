---
title: "Decoupling Payment Enrichment with Kafka and Spark, Part 3: What Did Decoupling Cost?"
description: "17 transactions matched across two Kafka topics to the millisecond: Spark added about 0.9–2.7 s. Why it varied, how I got it back to about 1 s, the partitioning bug the measurements exposed, and what a 20 ms fraud budget would actually require."
pubDatetime: 2026-12-14T09:20:00+05:30
tags:
  - field-notes
  - kafka
  - spark
  - latency
  - performance
  - fraud
  - architecture
  - poc
featured: false
draft: false
---

*Field Notes — practical lessons from things I've built, broken, or been asked about.*

> **Kafka + Spark Streaming POC: the series**
>
> 1. [Part 1: The problem, the design, and the Kafka concepts](/posts/decoupling-enrichment-kafka-design)
> 2. [Part 2: Inside the Spark enricher](/posts/inside-the-spark-enricher)
> 3. **Part 3: What did decoupling cost?** (you are here)

**Previously:** [Part 1](/posts/decoupling-enrichment-kafka-design) built the pipeline and a producer that knows the right answer for every event. [Part 2](/posts/inside-the-spark-enricher) opened up the Spark job and showed that it processes records in micro-batches. Now for the reason I built all of this:

> **The measurement goal:** isolate the time a transaction spends inside the enrichment step, from the moment it lands on the source topic to the moment its enriched copy lands on the output topic. That's the cost every downstream team pays for reading the enriched stream instead of the raw one, and it's the number that decides whether moving enrichment off the payment server is viable.

## Define the number before measuring it

It's tempting to measure "end to end", from the producer to the last consumer. That mixes in seven sources of delay, most of which Spark doesn't control. For an architecture decision the right question is narrower: **what does this one extra step cost?**

![The anatomy of spark_delay: A is the wait for the next micro-batch, B is parsing, joining and computing hop_n, and C is the write to Kafka plus the checkpoint commit.](/posts/measuring-the-cost-of-decoupling/p3-latency-anatomy.png)

```
spark_delay = ts(record in banking-transactions-enriched) − ts(same record in banking-transactions)
            = A  wait in the source topic for the next micro-batch
            + B  parse + join + hop_n
            + C  write to Kafka + checkpoint commit
```

The good news is that **Kafka already stores both timestamps.** Every record carries one, and both of my topics use the default `CREATE_TIME`, set by whichever client wrote the record: my Python producer for the source, Spark's internal producer for the enriched copy. All containers share one host clock, so clock drift isn't an issue here. Across machines, you'd switch both topics to `LogAppendTime` so the broker's clock is the only reference.

What this deliberately leaves out: the producer's `linger.ms` (before the source timestamp) and the downstream consumer's `poll()` wait (after the enriched timestamp). Neither is caused by Spark.

## How I measured, and two traps

My method was simple: in kafka-ui, pick a transaction on `banking-transactions`, find the same one on `banking-transactions-enriched`, and subtract the timestamps.

![kafka-ui showing messages on the source topic, banking-transactions, with their timestamps, partitions and offsets.](/posts/measuring-the-cost-of-decoupling/kafka-ui-source-topic.png)

![kafka-ui showing the same transactions on banking-transactions-enriched, each now carrying a hop_n field.](/posts/measuring-the-cost-of-decoupling/kafka-ui-enriched-topic.png)

**Trap 1: the UI rounds to whole seconds.** My first pair showed `22:49:25` and `22:49:26`. A displayed "1 s" could really be anything from 2 ms to 2 s. Exporting the message as JSON gives millisecond precision:

```
source    2026-12-07T17:19:25.419Z   partition 0   offset 65900
enriched  2026-12-07T17:19:26.786Z   partition 1   offset 50697   hop_n = 1
spark_delay = 1,367 ms
```

**Trap 2: payment amount alone isn't a unique key.** Two *different* transactions in my data had the same amount, 9,940.23. Match on **origin + destination + payment** together. Better still, put a transaction id in the event.

One method that **doesn't** work here: estimating Spark's delay from consumer-group lag with `kafka-consumer-groups.sh`. As Part 1 explained, Spark doesn't commit offsets to Kafka, so the broker has no lag figure for it. Use the timestamps.

## The results: 17 matched transactions

I collected these over about 8 days of the stack running, covering all four producer categories (`hop1`, `hop2`, `related_null`, `unknown_origin`).

![Spark delay for each of the 17 matched transactions. Delays climb towards 2.7 seconds before the cleanup and settle around 1 second after it.](/posts/measuring-the-cost-of-decoupling/p3-latency-samples.png)

| # | Source time (UTC) | Spark delay | Classification | Partition (src → sink) |
| --- | --- | --- | --- | --- |
| 11 | Nov 29 04:43:18.713 | 1,369 ms | null (`ZZ` origin) | 2 → 1 |
| 10 | Dec 6 09:00:03.915 | 1,059 ms | null (related) | 2 → 0 |
| 12 | Dec 6 12:05:28.798 | **859 ms** | hop_n = 2 | 1 → 2 |
| 9 | Dec 7 17:15:15.514 | 1,613 ms | hop_n = 1 | 0 → 1 |
| 2 | Dec 7 17:19:25.218 | 1,675 ms | hop_n = 2 | 1 → 2 |
| 1 | Dec 7 17:19:25.419 | 1,367 ms | hop_n = 1 | 0 → 1 |
| 3 | Dec 7 18:47:00.721 | 1,200 ms | hop_n = 1 | 2 → 1 |
| 7 | Dec 7 18:50:40.214 | 2,494 ms | hop_n = 1 | 1 → 0 |
| 8 | Dec 7 18:50:40.415 | 1,868 ms | hop_n = 2 | 2 → 0 |
| 6 | Dec 7 18:50:44.632 | 1,259 ms | null (`ZZ` origin) | 0 → 2 |
| 5 | Dec 7 18:50:45.234 | 2,710 ms | hop_n = 2 | 1 → 1 |
| 4 | Dec 7 18:50:47.042 | **2,699 ms** | hop_n = 2 | 1 → 1 |
| 13 | Dec 7 19:06:23.927 | 2,157 ms | hop_n = 2 | 0 → 1 |
| *cleanup* |  |  |  |  |
| 15 | Dec 7 19:27:47.630 | 1,042 ms | hop_n = 1 | 1 → 1 |
| 14 | Dec 7 19:27:49.034 | 1,004 ms | hop_n = 2 | 2 → 1 |
| 17 | Dec 7 19:30:35.827 | 1,073 ms | hop_n = 2 | 1 → 2 |
| 16 | Dec 7 19:30:39.436 | 1,431 ms | hop_n = 2 | 0 → 1 |

|  | n | min | median | mean | max |
| --- | --- | --- | --- | --- | --- |
| Before cleanup | 13 | 859 ms | **1,613 ms** | 1,718 ms | 2,710 ms |
| After cleanup | 4 | 1,004 ms | **1,058 ms** | 1,138 ms | 1,431 ms |
| All | 17 | 859 ms | 1,369 ms | 1,581 ms | 2,710 ms |

**Every `hop_n` matched the producer's `expected_hop_n`.** The enrichment was correct in all 17 cases.

The headline: **on a laptop with 5 events/sec, 3 partitions and 1 worker with 2 cores, the enrichment hop added about 0.9 to 2.7 seconds, typically about 1 to 1.6 seconds.** It also wasn't getting worse over time: samples from Nov 29 and Dec 7 sit in the same range. If Spark were falling behind, the delay would grow steadily (2 s, then 10 s, then 30 s) instead of varying around a level.

Seventeen samples won't give you a reliable p99. For that, dump both topics with `kafka-console-consumer.sh --property print.timestamp=true` and match them with a short script. But 17 was enough to answer the architectural question, and enough to show the patterns below.

## Micro-batching, visible in the data

Look at samples 1 and 2:

```
17:19:25.218  sample 2 lands in banking-transactions
17:19:25.419  sample 1 lands                        (+201 ms)
        … both wait for the next batch …
17:19:26.786  sample 1 written to enriched
17:19:26.893  sample 2 written to enriched          (same batch)
```

Sample 2 arrived **earlier** but waited **longer** (1,675 ms vs 1,367 ms). In a micro-batch every record leaves together, so the earliest arrival pays the most waiting time. That's the animation in [Part 2](/posts/inside-the-spark-enricher), appearing in real data. Samples 7 and 8 left Spark at **consecutive offsets** (54658 and 54659), so they were part of the same write. Samples 4 and 5 arrived 1.8 s apart, left 1.8 s apart, and had almost identical delays (2,699 and 2,710 ms): two consecutive batches with the same rhythm.

The main conclusion: **most of the second is spent waiting (term A) and committing (term C), not computing.** Looking up `hop_n` against a broadcast table of 1,000 rows takes milliseconds.

## The slowdown, and how I fixed it without adding hardware

Around 18:50 on Dec 7, delays rose to 1.9–2.7 s. My first instinct was the one most people have: add partitions or workers. Measuring first showed a different cause:

```powershell
docker stats --no-stream --format "table {{.Name}}`t{{.CPUPerc}}`t{{.MemUsage}}"
```

| Finding | Why it hurts |
| --- | --- |
| `spark-app` (the driver) at **1.63 GiB** | a long-running driver's heap grows, and garbage-collection pauses add hundreds of ms to a batch |
| `spark-worker` 1.07 GiB, `kafka` 1.12 GiB, `kafka-ui` 1.20 GiB | about 5 GB for the POC alone |
| **other projects' containers** running in the same Docker Desktop | competing for the same RAM and CPU |
| about 4 GB of build cache, 6 GB of unused images | disk pressure on the Docker VM |
| checkpoint folder: about 200 `offsets` + 200 `commits` files, **0.1 MB** | *not* the problem, so leave it alone |

Here's the fix I used, smallest step first:

```powershell
# 1. Stop containers that have nothing to do with this POC
docker stop <other-projects-containers>
# 2. Restart only the Spark JVMs: clears the heap, keeps the checkpoint
docker compose restart spark-worker spark-app
# 3. (optional) reclaim disk without touching Kafka data
docker builder prune -f ; docker image prune -f
```

The result: **1,004 / 1,042 / 1,073 / 1,431 ms. Median 1.06 s, down from 1.61 s.** I didn't add a partition or a worker.

What *not* to do, because each of these costs more than it saves:

- `docker compose down -v` or my `nuke` command, which delete the Kafka data.
- Add workers when Docker is already short of RAM, which makes GC worse.
- Add partitions when you aren't CPU-bound. At 5 events/sec, I wasn't.

The longer-term fix for this specific setup: put `/checkpoints` in a **named Docker volume** instead of a bind-mounted Windows folder. Every micro-batch writes small checkpoint files, and file I/O across the Windows/WSL2 boundary is slower than I/O on the Linux side.

## The bug I only found by measuring: same key, different partition

Look at the last column of the table. **14 of the 17 transactions landed on a different partition number after Spark.** Same origin account, same key, different partition.

With 3 partitions, two unrelated hash functions would agree about a third of the time by chance. I saw 3 of 17 agree, which fits that pattern. The cause was a real mismatch:

- My Python producer uses `confluent-kafka`, which is built on **librdkafka**. librdkafka's default partitioner, `consistent_random`, hashes keys with **CRC32**.
- Spark's Kafka sink uses the **Java** producer, whose default partitioner hashes keys with **murmur2**.

![The same key hashed by two clients. librdkafka's CRC32 and Java's murmur2 send it to different partitions.](/posts/measuring-the-cost-of-decoupling/p3-partitioner-mismatch.png)

The consequence is serious: **per-account ordering isn't preserved on the enriched topic.** Every payment from account A is in order on `banking-transactions`, but after Spark they can be spread across partitions of `banking-transactions-enriched`. Any downstream service that relies on "same account, same partition, in order" (running balances, transaction sequences, velocity rules) loses that guarantee without any error.

The fix is one line in the producer, which makes librdkafka hash keys the same way as Java clients:

```python
producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "client.id": CLIENT_ID,
    "linger.ms": 50,
    "enable.idempotence": True,
    "partitioner": "murmur2_random",   # match the Java/Spark default partitioner
})
```

> **Architect's rule:** "same key, same partition" only holds while **every producer uses the same hash function.** In a system that mixes Python, Go or .NET clients (librdkafka) with Java, Spark or Kafka Streams, check the partitioner explicitly.

## Scaling knobs and their ceilings

The instinctive response to latency is "add partitions, add workers". That only helps once you're actually limited by throughput, and only up to a hard ceiling:

```
useful parallelism = min(source partitions, total executor cores)
```

| Workers × cores | Total cores | Useful with 3 partitions | Idle |
| --- | --- | --- | --- |
| 1 × 2 (mine) | 2 | 2 | 0 |
| 2 × 2 | 4 | 3 | 1 |
| 4 × 2 | 8 | 3 | 5 |

![With 3 partitions, any executor cores beyond the third sit idle.](/posts/measuring-the-cost-of-decoupling/p3-scaling-ceiling.png)

Adding cores beyond the partition count only adds memory and GC overhead. To raise the ceiling, **increase partitions first** (noting that it changes which partition each key maps to, and partitions can't be reduced later), **then add cores up to that number**, and keep a few cores free for the broker, the driver and the OS.

When to use which lever:

| What you observe | Bottleneck | Lever |
| --- | --- | --- |
| processing rate < input rate, lag growing | throughput | more partitions + cores |
| batch time dominated by `walCommit` | checkpoint storage | faster storage / named volume |
| batch time dominated by `addBatch` | computation | more cores, cache the static table (Part 2) |
| delay varies, then drifts upward over hours | JVM heap / GC | right-size the heap, restart or recycle executors |
| very low event rate | waiting for batches | nothing; this is how micro-batching behaves |

## When latency becomes correctness: is this fast enough for fraud?

**The scenario that sets the budget.** A customer sends their cousin $500 by instant transfer. For that customer the cousin is hop 2, a known relationship. If `hop_n` feeds the allow/block decision, latency stops being a performance metric and becomes a **correctness** metric. If the signal arrives late, the decision is made without it. That produces either a false positive (the cousin's payment is blocked) or a false negative (a fraudulent payment goes through because the signal wasn't there in time).

Payment authorisation budgets are measured in tens of milliseconds, and half a second is already far too slow. So the architect's question is: given a Spark delay of *x* ms, how far can tuning bring it down, and where does the engine itself set a floor?

### What you can still tune in Spark

| Lever | Term | Why |
| --- | --- | --- |
| Leave the trigger at its default ("start the next batch as soon as the last one finishes") | A | a fixed `processingTime` trigger can only **add** waiting |
| Keep batches small with `maxOffsetsPerTrigger` | A, B | every record in a batch waits for the slowest one |
| Partitions ≈ executor cores, sized for peak load | A | stops records queuing under load |
| Cache the static table, or keep the graph as a lookup map in memory | B | avoids rescanning it every batch (the 96.3 KiB stage in Part 2) |
| JVM expressions only, no Python UDFs | B | a Python UDF adds serialisation cost to every batch |
| Fast checkpoint storage, skip empty batches, async progress tracking (Spark 3.4+) | C | takes checkpoint I/O off the critical path |
| Sink producer `linger.ms=0`, same availability zone (AZ) as the brokers | C | no batching delay, no cross-AZ round trips |
| Right-sized heap, a low-pause garbage collector (G1/ZGC), no unrelated apps on the same nodes | all | the GC effect from the slowdown above, in production form |

Done well, this kind of job could plausibly get from about 1 s down to around 100 ms typical and a few hundred ms at p99. I haven't measured that; it's my reasoning about where the floor is.

### What Spark won't do

**A dependable 20 ms p99 for a join between a stream and a lookup table isn't what Structured Streaming is designed for.** Every micro-batch carries fixed costs (task scheduling, RPC to the executors, the checkpoint commit) before any lookup runs. Continuous processing mode lowers latency but doesn't support this kind of join. No amount of tuning gets you below that floor.

### How I'd split it: two paths

![Two paths. The fast path decides in milliseconds from an in-memory copy of the graph, while Spark stays on the slow path, publishing the enriched topic and refreshing the graph.](/posts/measuring-the-cost-of-decoupling/p3-fast-slow-path.png)

- **Fast path (the decision):** the authorisation service looks up `hop_n` **in memory or in a local cache**, using the *same* graph Spark maintains. My cousin at hop 2 is recognised within the request.
- **Slow path (the record of what happened):** Spark (or Flink) reads the same event, applies heavier rules and models, and publishes `banking-transactions-enriched` for AML, operations and analytics, where a delay of one second is fine.
- **The two paths connect** because the slow path rebuilds the graph and publishes it to the fast path's cache, on a schedule or as a stream of changes.

This also addresses both failure cases. A **false positive** (blocking the cousin) happens when the *decision* lacks `hop_n`, which the cache fixes. A **false negative** can't be fixed by a label that arrives a second after an instant payment has already settled. That label is still valuable for recovery, investigation and retraining models.

If the fast path also has to be a stream processor, these are rough orders of magnitude to start from (not benchmarks I ran):

| Engine | Typical latency class | Fit for a lookup-table join |
| --- | --- | --- |
| In-process lookup (service + local or Redis cache) | low single-digit ms | best for `hop_n` |
| Kafka Streams | tens of ms | stream-table joins are what it's built for |
| Flink (record at a time) | tens of ms | strong |
| Spark Structured Streaming | ~100 ms and up | throughput, complex SQL, large batches |

## What I'd tell someone starting this POC

1. **Decide exactly what you're measuring** (here, `ts_enriched − ts_source`) before you choose tools.
2. **Use the timestamps Kafka already stores**, at millisecond precision, and match on more than one field.
3. **Micro-batch delay is mostly waiting, not computing.** The first record into a batch waits longest.
4. **When delay drifts, check memory before adding hardware.** A Spark restart and freeing RAM took me from 1.61 s to 1.06 s.
5. **Check the partitioner whenever two client libraries share a topic.** My ordering broke without any error.
6. **Match the engine to the latency budget.** Spark is an excellent slow path and the wrong tool for a 20 ms decision.

### Where this POC goes next

- Add `"partitioner": "murmur2_random"` and re-check that the source and enriched partitions match.
- Add a `transaction_id` and make the enriched topic safe to deduplicate (Part 2's at-least-once point).
- Cache the static table, then re-measure with a scripted p50/p95/p99 over thousands of events.
- Build the fast path: a Kafka Streams or in-process lookup against the same graph, measured with the same method.

Thanks for reading the series. If you ran it yourself, the code is at [github.com/tarun-jethwani/Kafka_transactions_poc](https://github.com/tarun-jethwani/Kafka_transactions_poc), and I'd like to hear how your numbers compare.

> **Kafka + Spark Streaming POC: the series**
>
> 1. [Part 1: The problem, the design, and the Kafka concepts](/posts/decoupling-enrichment-kafka-design)
> 2. [Part 2: Inside the Spark enricher](/posts/inside-the-spark-enricher)
> 3. **Part 3: What did decoupling cost?** (you are here)

*Sources: [Standardized Hashing across Java and Non-Java Producers (Confluent)](https://confluent.io/blog/standardized-hashing-across-java-and-non-java-producers), [librdkafka vs Java Client: 10 Config Defaults That Differ (Conduktor)](https://www.conduktor.io/blog/librdkafka-vs-java-client), [Structured Streaming Programming Guide (Apache Spark)](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html); measurements from the POC at [github.com/tarun-jethwani/Kafka_transactions_poc](https://github.com/tarun-jethwani/Kafka_transactions_poc).*
