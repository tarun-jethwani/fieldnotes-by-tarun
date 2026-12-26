---
title: "Kafka vs Message Queues: I Knew When to Use Each, But Not Why"
description: "The real difference between Kafka and a message queue isn't streaming vs batch. It's who keeps track of what has been processed."
pubDatetime: 2026-11-18T09:00:00+05:30
tags:
  - field-notes
  - messaging
  - kafka
  - rabbitmq
  - message-queues
  - system-design
  - architecture
featured: false
draft: false
---

*Field Notes — practical lessons from things I've built, broken, or been asked about.*

## The rule I carried around

For years, my mental model was simple:

> **High-velocity streaming data → Kafka.**
>
> **Batch processing, or jobs that take more than a couple of minutes → a queue** (RabbitMQ, ActiveMQ, Azure Service Bus).

It usually picked the right tool. But if you'd asked me *why*, I couldn't have told you. Why can't Kafka handle a 10-minute job? Why can't RabbitMQ handle a million events a second? What's actually different under the hood?

So I dug in. It turns out the rule is built on the wrong axis. The real dividing line isn't job duration or "streaming vs batch".

**It's who keeps track of what has been processed.**

Once that clicked, everything else followed.

## The root difference: a to-do list vs a ledger

**A message queue is a smart broker with simple consumers.**
The broker tracks the state of *every single message*: delivered or not, to which consumer, acknowledged or not. Once a consumer acknowledges a message, it's deleted.

Think of a **shared to-do list**. You take a task, finish it, tick it off, and it's gone.

![A message queue. The producer enqueues messages, each one goes to a single worker, and the broker deletes it once that worker acknowledges it.](/posts/kafka-vs-message-queues/message-queue.gif)

**Kafka is a simple broker with smart consumers.**
The broker appends messages to a log on disk and keeps them for a retention period (say 7 days), whether or not anyone has read them. It doesn't track individual messages. Each consumer group stores a single number per partition, its **offset**, meaning "I've read up to here".

Think of a **ledger**. The broker keeps writing pages. Each reader keeps their own bookmark.

![A Kafka log for one partition. The producer appends to the right, older records expire by retention, and each consumer group keeps its own offset into the same log.](/posts/kafka-vs-message-queues/kafka-log.gif)

Everything below is a consequence of this one design choice.

## Why Kafka is fast at high volume

Because it's "just a log":

1. **Sequential disk I/O.** Writes are appends to the end of a file; reads are linear scans. With the operating system's page cache doing most of the work, this gets close to memory speed.
2. **No per-message bookkeeping.** Consuming a message doesn't change broker state. A consumer reading a million messages moves one integer.
3. **Zero-copy.** Kafka uses the OS `sendfile` call to push bytes from the page cache straight to the network socket, never copying them through the application.
4. **Batching and compression end to end.** Producers send batches, the broker stores batches, consumers fetch batches. You pay overhead per batch, not per message.
5. **Horizontal scaling through partitions.** A topic is split into partitions spread across brokers. Add partitions and brokers, and throughput grows roughly linearly.
6. **Many readers are cheap.** Ten consumer groups on one topic means ten bookmarks into one log. With a queue, ten independent consumers means fanning out copies into ten queues: ten times the storage and ten times the work.

## Why queues struggle at high volume

Taking RabbitMQ as the example:

- **Per-message state** costs CPU and memory on every message: delivery tags, acks, redeliveries, deletes.
- **A queue is a single process.** RabbitMQ is built on Erlang, and each queue runs as one process on one core. A single hot queue can't scale out unless you shard it yourself.
- **It's designed for short queues.** When backlog builds up, memory pressure triggers flow control and slows producers down. Kafka doesn't care: a week of unread data is normal.
- **No replay.** Once a message is acked, it's gone. If a new service needs last week's events, too bad.

As a rough guide, RabbitMQ handles tens of thousands of messages per second per queue; a Kafka cluster handles hundreds of thousands to millions. Treat those as orders of magnitude, not benchmarks.

## Why Kafka struggles with slow jobs

This is the part my "couple of minutes" rule was hinting at, without me knowing the mechanism:

1. **An offset is a position, not a set of ticks.** If messages 4, 5 and 6 are in flight and 5 and 6 finish first, you still can't commit past 4. One slow message holds back the whole partition. That's **head-of-line blocking**.
2. **Parallelism is capped by partition count.** In a consumer group, each partition goes to exactly one consumer. Six partitions means at most six workers, even if you start twenty. With a queue, you just add workers.
3. **Slow consumers trigger rebalances.** Kafka expects consumers to call `poll()` regularly. If processing exceeds `max.poll.interval.ms` (5 minutes by default), the coordinator decides the consumer is dead, reassigns its partitions, and someone else reprocesses the same messages. A 40-minute job would loop through rebalances unless you engineer around it.
4. **No per-message retry or dead-lettering out of the box.** A failing message either blocks the partition or you build retry topics and dead-letter topics yourself. Queues give you `nack`, requeue and dead-letter queues for free.

So "more than a couple of minutes" was never the real threshold. The real signal is: **independent units of work, with uneven durations, that each need their own ack and retry.** That's what a queue is for.

## A concrete example

I once built a job queue for a batch app running heavy NumPy/Pandas calculations, limited to two concurrent jobs by RAM and CPU. Before the queue, users came back every 15 minutes to check whether a slot had freed up. After it, they submitted eight jobs at once and walked away.

Run that through the lens above:

- Each message is a **task** to run exactly once, not an event to keep.
- Jobs take minutes and vary in length, so Kafka's head-of-line blocking and poll timeouts would hurt.
- We needed **exactly two** in flight, which a queue gives you directly: two workers, each taking one message at a time (`prefetch_count=1`).
- We needed a crashed job to go back on the queue, and a repeatedly failing job to be set aside. That's acks and a dead-letter queue, built in.

A queue wins on every point. My rule of thumb got the right answer, but now I know why.

## Side by side

|                                  | Message queue (e.g. RabbitMQ)                    | Kafka                                          |
| -------------------------------- | ------------------------------------------------ | ---------------------------------------------- |
| Data model                       | Queue: delete on ack                             | Log: retain for a set period                   |
| Who tracks progress              | Broker, per message                              | Consumer, one offset per partition             |
| Delivery                         | Broker pushes to consumers                       | Consumers pull                                 |
| Scaling consumers                | Add workers anytime                              | Capped by partition count\*                    |
| Ordering                         | Per queue, weakened by multiple consumers and requeues | Strict within a partition (per key)      |
| Replay                           | No                                               | Yes, rewind the offset                         |
| Routing                          | Rich (exchanges, bindings, filters)              | Basic (topic + key), so design topics carefully |
| Retries / dead-letter queue      | Built in                                         | Build it yourself\*                            |
| Fan-out to many readers          | Copies messages per queue                        | Free: separate offsets                         |
| Sweet spot                       | **Commands / jobs**: "do this once"              | **Events / facts**: "this happened"            |

\* *Changing with Kafka share groups. See "The line is blurring" below.*

## A better decision rule

Instead of "streaming vs batch", ask three questions:

1. **Is each message a task to be done once, or a fact that happened?**
   Task → queue. Fact → log.
2. **Does anyone need to re-read history, or will several independent consumers read the same data?**
   If yes → Kafka.
3. **Do messages need individual acks, retries, priorities or complex routing?**
   If yes → a queue (RabbitMQ, ActiveMQ, Azure Service Bus, SQS).

A batch-job system answers *task*, *no*, *yes*, so it gets a queue. A clickstream, trading events, or change-data-capture feeding five downstream systems answers the opposite, so it gets Kafka. Many real systems need both: queues for commands, a log for events.

## The line is blurring

Both sides are borrowing from each other:

- **RabbitMQ Streams** adds an append-only, replayable log inside RabbitMQ.
- **Kafka share groups (KIP-932, "Queues for Kafka")** add queue-style consumption. Multiple consumers can process the same partitions cooperatively, scale beyond the partition count, and acknowledge, release, reject or extend the lock on individual records. That last part directly targets long-running jobs. It arrived as early access in Kafka 4.0, moved to preview in 4.1, and became production-ready in Kafka 4.2.

So "Kafka can't do queues" is becoming an outdated answer. But the trade-off underneath — broker-tracked messages vs consumer-tracked offsets — is still the clearest way to understand *why* each system behaves the way it does, and what you're paying for when you pick one.

## TL;DR

- The real difference isn't streaming vs batch. It's **who tracks progress**: the broker per message (queues) or the consumer per partition (Kafka).
- Kafka is fast because it's a log: sequential I/O, no per-message state, zero-copy, batching, partitions.
- Kafka struggles with slow, independent jobs: head-of-line blocking, partition-capped parallelism, rebalances, DIY retries.
- Queues struggle at very high volume: per-message state, single-process queues, no replay.
- **Queues for commands. Logs for events.**
