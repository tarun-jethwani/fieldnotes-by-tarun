---
title: "Decoupling Payment Enrichment with Kafka and Spark, Part 1: The Design and the Kafka Concepts Behind It"
description: "Why I moved a transaction-enrichment step off the main path into its own Kafka → Spark → Kafka pipeline, how I designed test data that checks itself, and the Kafka concepts I had to learn along the way."
pubDatetime: 2026-12-14T09:00:00+05:30
tags:
  - field-notes
  - kafka
  - spark
  - streaming
  - banking
  - system-design
  - poc
featured: false
draft: false
---

*Field Notes — practical lessons from things I've built, broken, or been asked about.*

> **Kafka + Spark Streaming POC: the series**
>
> 1. **Part 1: The problem, the design, and the Kafka concepts** (you are here)
> 2. [Part 2: Inside the Spark enricher](/posts/inside-the-spark-enricher)
> 3. [Part 3: What did decoupling cost?](/posts/measuring-the-cost-of-decoupling)
>
> Code: [github.com/tarun-jethwani/Kafka_transactions_poc](https://github.com/tarun-jethwani/Kafka_transactions_poc) (main branch)

In my [last field note](/posts/kafka-vs-message-queues) I worked out *why* Kafka and message queues behave differently. The short version: in a queue the broker tracks every message, while in Kafka each consumer keeps its own bookmark into a log that doesn't change when it's read.

Theory only goes so far, so I built something. This series covers a proof of concept (POC) I ran over a few weeks. It has a Kafka stream of banking transactions, a Spark Structured Streaming job that enriches each one, and a second Kafka topic that downstream services can read. Along the way the POC kept showing me things the documentation only describes in the abstract, and a couple of explanations I was first given turned out to be wrong. I've organised what I learned into knowledge blocks. Each one starts from something you can see in the running system, explains the mechanism, and ends with a rule worth keeping for production designs.

- **Part 1 (this post):** the problem, the architecture, test data that verifies itself, and five knowledge blocks on partitions, replication, consumer groups, offsets and retention.
- **Part 2:** the Spark job itself: how the cluster is laid out, micro-batches, the broadcast join, checkpoints, and how to read the Spark UI.
- **Part 3:** the numbers. How much delay Spark adds, why it varied, a partitioning bug I only found by measuring, and whether this design could ever sit in a fraud decision.

## The problem I wanted to solve

Picture a payments platform. Every transaction is an event, and other teams want more context on each one before they act on it. My example of that context is a **counterparty hop count**:

> For a payment from account **A** to account **B**:
>
> - Is B someone A pays directly? → **hop 1**
> - Is B someone that A's counterparties pay? → **hop 2**
> - Neither, or A isn't in our graph at all? → **null**

Banks use this kind of relationship signal in anti-money-laundering (AML) monitoring, for example to spot circular fund flows, layering, or indirectly related parties. It also feeds fraud scoring ("this payee is your cousin's landlord, not a stranger"). My reasoning for stopping at two hops: by hop 3, most account networks are so densely connected that almost everyone is related to everyone, so the signal stops being useful.

![The counterparty graph. Accounts A pays directly form the hop 1 ring, their counterparties form the hop 2 ring, and everything else is null.](/posts/decoupling-enrichment-kafka-design/p1-hop-network.png)

The architectural question was the reason for the POC:

> **Can I move this enrichment off the main payment server entirely?** The payment service just publishes the raw event. A separate job enriches it and publishes the result to a *new* topic that any downstream service can subscribe to. **And if I do that, how much delay does the extra hop add?**

Part 3 answers the delay question with measurements. This post covers how the pipeline is built.

## The architecture

![The pipeline. The producer writes to banking-transactions, Spark enriches each event, writes it to banking-transactions-enriched, and a consumer reads the result.](/posts/decoupling-enrichment-kafka-design/p1-architecture.gif)

Everything runs in Docker Compose:

| Service | Role |
| --- | --- |
| `kafka` | Single broker in KRaft mode (no ZooKeeper), with two listeners: `kafka:19092` for other containers and `localhost:9092` for my Windows host |
| `kafka-init` | One-shot container that creates `banking-transactions` and `banking-transactions-enriched`, 3 partitions each |
| `seed-init` | One-shot container that builds the account graph once and writes `accounts.parquet` |
| `producer` | Publishes synthetic transactions at 5 events/sec |
| `spark-master`, `spark-worker`, `spark-app` | A small Spark cluster running the `hop_enricher.py` streaming job (Part 2) |
| `consumer` | A small reader that prints the enriched events |
| `kafka-ui` | A web UI for browsing topics, messages and consumer groups |

Two side notes from the build:

- **Run Kafka in a container, not natively on Windows.** Kafka is developed and run on Linux, and it has long-standing problems with file locking and log cleanup on Windows. With Docker Desktop's WSL2 backend you get real Linux Kafka, the same code path as production, while still driving it from PowerShell.
- **The two listeners are the setting most likely to trip you up.** Containers talk to `kafka:19092` and scripts on the host talk to `localhost:9092`. If `KAFKA_ADVERTISED_LISTENERS` is wrong, you get the classic "kafka-ui can connect but my script can't" problem.

The event itself is deliberately minimal:

```json
{"origin_bank_account_number": "GB60UVNM09379660334191",
 "destination_bank_account_number": "GB92DGTA80882351305231",
 "payment": 3714.96}
```

The enriched version is the same event plus one field: `"hop_n": 1`.

## Design decision: test data that verifies itself

This is the decision I'm happiest with, and it's useful well beyond Kafka.

My first producer used Faker to generate random IBANs. That worked fine as a load generator and was useless as a test. When origin and destination are random, nearly every transaction is between strangers, so Spark labels almost everything `null` and you have no way to tell a working enricher from a broken one.

So I split the work into two parts.

### 1. A deterministic account universe

The seeder (`seed/generate_accounts.py`) generates 1,000 IBANs and, for each account, a list of direct counterparties (`hop1`, capped at 10) and a list of counterparties of counterparties (`hop2`, capped at 30). It writes the result as Parquet once. **The producer and the Spark job both read this same file**, so they agree on what the graph looks like.

```python
def build_hop2(accounts, hop1, cap):
    """hop2(A) = (union of hop1(B) for B in hop1(A)) - {A} - hop1(A), truncated to cap."""
    hop2 = {}
    for a in accounts:
        reach = set()
        for b in hop1[a]:
            reach.update(hop1[b])
        reach.discard(a)
        reach -= set(hop1[a])
        ordered = sorted(reach)
        if len(ordered) > cap:
            ordered = ordered[:cap]
        hop2[a] = ordered
    return hop2
```

A note on the caps, from the banking side. A typical retail customer has somewhere between dozens and a hundred-odd distinct counterparties over a lifetime; businesses and corporates have far more. A cap of 10 is low for real life but keeps the demo readable. Hop 2 is where the "small world" effect kicks in: with about 10 direct counterparties, each with about 10 of their own, you can reach roughly 100 accounts. In my seeded graph, each account can reach 86 to 100 accounts at hop 2 (about 95 on average) before the cap of 30 cuts that down. One honest caveat: I keep the *alphabetically first* 30. A real system would keep the most frequent or most recent counterparties, or skip pre-computing hop 2 and query a graph database when it's needed.

### 2. A producer that knows the answer

The producer (`producer/producer.py`) loads the same graph and samples each event from one of four categories in a configurable mix:

| Category | Origin | Destination | Spark *should* say |
| --- | --- | --- | --- |
| `hop1` (40%) | any known account | one of its hop1 accounts | `hop_n = 1` |
| `hop2` (30%) | known account | one of its hop2 accounts | `hop_n = 2` |
| `related_null` (20%) | known account | an unrelated account | `null` |
| `unknown_origin` (10%) | a made-up `ZZ…` IBAN | any account | `null` |

```python
def mint_unknown_iban(known: set[str], rng: random.Random) -> str:
    """Mint an IBAN-shaped string guaranteed not to be in `known`.

    Uses ISO-3166 reserved code "ZZ" so the value is visually distinct from
    real Faker IBANs and easy to spot in logs / kafka-ui.
    """
    digits = "0123456789"
    while True:
        candidate = "ZZ" + "".join(rng.choices(digits, k=20))
        if candidate not in known:
            return candidate
```

Each event is logged together with its **`expected_hop_n`**. The expected value is *not* sent to Kafka, because Spark has to work it out from the three fields and the graph alone. That gives me an end-to-end check: for any transaction, the producer's prediction and the `hop_n` on the enriched topic must match. The `ZZ` prefix is a small debugging aid. ISO 3166 reserves `ZZ` as a user-assigned code, so no real IBAN starts with it, and these events are easy to spot in kafka-ui.

> **Architect's rule:** when you build a pipeline that labels data, make your generator produce cases where the correct answer is known, in proportions you control. Then "is it working?" becomes "do the two logs agree?"

### The producer settings that matter

```python
producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "client.id": CLIENT_ID,
    "linger.ms": 50,
    "enable.idempotence": True,
})
...
key = txn.origin_bank_account_number.encode("utf-8")
producer.produce(topic=TOPIC, key=key, value=payload, on_delivery=delivery_report)
```

- **The key is the origin account.** Kafka hashes the key to choose a partition, so every payment from one account goes to the same partition and stays in order. Keep this in mind, because Part 3 shows this guarantee quietly breaking after the Spark step.
- **`linger.ms=50`** lets the client batch messages for up to 50 ms, trading a little latency for throughput. That 50 ms is part of the total delay, though it happens *before* the delay Part 3 measures.
- **`enable.idempotence=True`** means a retry after a lost acknowledgement doesn't write a duplicate. It also turns on `acks=all`. Python's `confluent-kafka` doesn't enable it by default, so set it explicitly.
- **`produce()` is asynchronous.** You have to call `poll()` regularly or delivery callbacks never run, and `flush()` on shutdown or messages still in the buffer are lost. The producer catches both SIGINT (Ctrl+C) and SIGTERM (`docker stop`) so it can drain cleanly.

## Five Kafka concepts the POC made concrete

Once the stack was running, kafka-ui showed things the documentation had only described in the abstract. Each block below starts from something visible in the POC, explains what's going on underneath, and ends with a rule worth keeping for production designs.

### Knowledge block 1: Kafka keeps a ledger of bookmarks in `__consumer_offsets`

**Seen in the POC:** an extra topic marked **IN** (internal) appeared next to my two topics, and its message count kept rising: 70 records, then 1,220 about 21 minutes later.

**What's happening:** `__consumer_offsets` is where Kafka stores each consumer group's position. Whenever a group commits, the client writes a small record of the form *(group, topic, partition) → offset*. When a consumer restarts, it reads that record and resumes from there.

The growth is simply the commit rate. My consumer auto-commits every 5 seconds (`auto.commit.interval.ms=5000`) for each of its 3 partitions:

```
3 partitions × (60 s / 5 s) = 36 commit records per minute, plus group metadata
observed: (1,220 − 70) / ~21 min ≈ 55 per minute
```

It never fills the disk, because the topic is **compacted** (`cleanup.policy=compact`): Kafka eventually keeps only the latest record for each key. It has 50 partitions (the `offsets.topic.num.partitions` default) so that commits from thousands of groups can be spread across brokers.

> **Architect's rule:** a steadily growing offsets topic is a sign of a healthy consumer, not a leak. If it *stops* growing while the consumer is meant to be running, that's when to investigate.

### Knowledge block 2: Partitions buy parallelism; replicas buy survival

**Seen in the POC:** kafka-ui showed `banking-transactions` with **3 partitions, replication factor 1, 0 out-of-sync replicas, 47,728 messages, 10 MB**. Each number answers a different design question.

![Partitions spread a topic out by key across brokers, and replicas copy each partition to other brokers so it survives a broker failure.](/posts/decoupling-enrichment-kafka-design/p1-partitions-replicas.png)

| Setting | The question it answers | My POC | Typical production |
| --- | --- | --- | --- |
| **Partitions** | How many consumers in a group can read in parallel, and at what level is order guaranteed? | 3: at most 3 parallel readers; ordering per partition | tens to hundreds, sized for catch-up after an outage, not average load |
| **Replication factor (RF)** | How many broker failures can a partition survive? | 1: lose the broker, lose the data | 3: one leader, two followers |
| **In-sync replicas (ISR)** | Which copies are current enough to count towards `acks=all`? | always just the one broker | the first place a struggling broker shows up |

Two things follow from this:

- **Ordering is only guaranteed within a partition,** so the message key is a design decision, not a detail. I keyed by origin account so each account's payments stay in sequence.
- **A follower that falls behind** (slow disk, garbage-collection pause, network issue) leaves the ISR. `acks=all` then waits only for the copies that remain, so durability quietly weakens before anything actually fails.

A useful side calculation: 10 MB ÷ 47,728 ≈ **210 bytes per event on disk**, which is the figure you'd use to size retention.

> **Architect's rule:** set the partition count for your worst catch-up scenario, since you can add partitions later but never remove them. Use RF=3 for anything you can't afford to lose.

### Knowledge block 3: Consumer groups are created by use, not by configuration

**Seen in the POC:** the enriched topic showed one active consumer, even though I didn't remember setting one up. It was the `consumer` service in my Compose file, using `group.id=banking-consumer-enriched`.

**What's happening:** Kafka has no step where you create a group. **A group exists as soon as a client connects with that `group.id` and subscribes.** That's the opposite of RabbitMQ, where queues are declared in advance. A group disappears just as quietly: once its clients stop, its committed offsets expire after `offsets.retention.minutes` (7 days by default).

That makes the `group.id` string carry a lot of meaning:

![Consumers in the same group share the partitions between them, while consumers in different groups each receive every record.](/posts/decoupling-enrichment-kafka-design/p1-consumer-groups.gif)

| Two consumers with… | Result |
| --- | --- |
| the **same** group id | they share the partitions between them (scaling out) |
| **different** group ids | each receives every message independently (fan-out) |
| a **new** group id + `auto.offset.reset=earliest` | a full replay from the oldest retained record, at no cost |

> **Architect's rule:** treat group ids like service identities, one per logical reader. I used `banking-consumer` in Phase 1 and `banking-consumer-enriched` in Phase 2. Reusing the old id on a new topic would have meant resuming from offsets that belong to a different stream.

### Knowledge block 4: The consumer owns its progress, even when the broker stores it

**Seen in the POC:** in [my last field note](/posts/kafka-vs-message-queues) I wrote that in Kafka, *consumers* track progress. Yet here was the broker storing offsets. Both turn out to be true once you separate who **owns** progress from who **stores** it.

|  | RabbitMQ / ActiveMQ | Kafka |
| --- | --- | --- |
| Who owns "this message is done"? | Broker | Consumer |
| What does acknowledging do? | **Deletes** the message | **Records a number**; the message is untouched |
| Can another reader still read it afterwards? | No | Yes, from any offset still retained |
| Where is progress stored? | Inside the queue | Wherever the consumer chooses. `__consumer_offsets` is only the default |

`__consumer_offsets` is a **storage service** Kafka offers so that every team doesn't have to build its own. The broker never acts on it.

The POC shows this clearly. kafka-ui lists my Python consumer's group with a lag figure, but the **Spark job reading `banking-transactions` shows no lag at all**, because Spark keeps its bookmark in its own checkpoint folder (Part 2) and never commits to Kafka.

![One log, two readers. The Python consumer's bookmark lives in __consumer_offsets, while Spark's lives in its own checkpoint folder.](/posts/decoupling-enrichment-kafka-design/p1-bookmarks.gif)

You can see it for yourself with a one-off reader in a new group:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server kafka:19092 --topic banking-transactions-enriched `
  --from-beginning --group one-off-reader-$(Get-Random)
```

Every message is printed again, and the existing group's lag doesn't change.

> **Architect's rule:** in Kafka, reading never changes the log. This is what makes replay, auditing and adding new consumers cheap, and it's why progress has to be owned by each reader.

### Knowledge block 5: Kafka separates the producer's timeline from the consumer's

**The scenario:** payments never stop, but enrichment jobs get deployed, crash and get paused. Suppose the enricher is down for a full day. Three design questions follow: where does it resume, does the backlog survive, and how do you clear it while new traffic keeps arriving?

**Producers don't notice the outage.** Writing and reading are independent, so `banking-transactions` just gets longer.

![Consumer lag rises while the enricher is down and drains after it restarts. Retention is the hard limit on how long the outage can last.](/posts/decoupling-enrichment-kafka-design/p1-outage-backlog.png)

**Where a reader resumes depends on where it keeps its bookmark:**

| Reader | Bookmark lives in | With no bookmark yet |
| --- | --- | --- |
| Spark Structured Streaming | its checkpoint folder (`offsets/`, `commits/`) | `startingOffsets`, **first run only** |
| A plain Kafka client | `__consumer_offsets`, per group | `auto.offset.reset`: `earliest`, `latest` or `none` |

**Retention, not consumption, decides how long data lasts.** By default old segments are deleted after 7 days (`log.retention.hours=168`) whether or not anyone has read them. `retention.ms` and `retention.bytes` are independent limits, and whichever is reached first applies. Compacted topics keep the latest value per key, and tiered storage (open-source Kafka 3.6 and later) moves old segments to object storage cheaply.

**The real failure case** is an outage that lasts *longer than retention*. The saved offset then points at deleted data. Spark's default `failOnDataLoss=true` makes the job fail rather than skip the gap silently.

**How to clear a backlog,** from least to most drastic:

1. **Wait for it to drain.** If processing is faster than production, lag shrinks steadily. Alert on lag that stays high, not on short spikes.
2. **Scale out to the partition count.** A group can't have more active consumers than the topic has partitions.
3. **Limit batch size** in Spark with `maxOffsetsPerTrigger`, so the first batch after an outage doesn't try to load a million records.
4. **Split into a live reader and a backfill reader.** One group jumps to `latest` so today's data is handled promptly; a second group works through the backlog on extra capacity.
5. **Skip the backlog** (`--reset-offsets --to-latest`). Acceptable for stale market data, almost never for payments.

> **Architect's rule:** retention must be longer than your worst realistic outage, with margin. Over-provision partitions for the day you need to catch up.

## What I took away from Part 1

1. **The message key decides the partition, and so the ordering.** It's the biggest design decision a producer makes.
2. **A consumer group is just a string.** It exists as soon as a client uses it, and using a new one gives you a free replay.
3. **Offsets belong to the consumer, even when the broker stores them.** Spark proves it by storing its own.
4. **Retention, not consumption, deletes data.** Size it for your worst outage.
5. **Design test data where the right answer is known.** It's the cheapest end-to-end test available.

## Next: Part 2

So far Spark has been a box labelled "hop-enricher". [In Part 2](/posts/inside-the-spark-enricher) I open it up. It covers which of the three Spark containers actually runs my code, what a micro-batch is, why a single `broadcast()` call matters so much, what the checkpoint folder protects you from, and how to read the 33,000-row Stages page that I initially took for a bug. It also covers the crash loop that produced 73 "completed" applications before anything worked.

> **Kafka + Spark Streaming POC: the series**
>
> 1. **Part 1: The problem, the design, and the Kafka concepts** (you are here)
> 2. [Part 2: Inside the Spark enricher](/posts/inside-the-spark-enricher)
> 3. [Part 3: What did decoupling cost?](/posts/measuring-the-cost-of-decoupling)

*Sources: Kafka and Confluent documentation for retention, compaction and consumer-group defaults; the POC code at [github.com/tarun-jethwani/Kafka_transactions_poc](https://github.com/tarun-jethwani/Kafka_transactions_poc).*
