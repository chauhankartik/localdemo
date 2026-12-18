# Module 1 — Producers & Consumers Fundamentals

> Pairs with: [SimpleProducer.java](SimpleProducer.java) · [SimpleConsumer.java](SimpleConsumer.java)

---

## 1. How a `KafkaProducer` Works Internally

When you call `producer.send(record)`, it does **not** immediately open a network call per message:

```mermaid
flowchart LR
    A["producer.send(record)"] --> B["Serializer<br/>(Object -> byte[])"]
    B --> C["Partitioner<br/>(picks partition 0..N-1)"]
    C --> D["RecordAccumulator<br/>(in-memory per-partition batches)"]
    D --> E["Sender I/O Thread<br/>(async network send to leader broker)"]
    E --> F["Callback executed<br/>(RecordMetadata or Exception)"]
```

- **Kafka only stores raw `byte[]`:** Keys and values are serialized by the producer and deserialized by the consumer. The broker never parses message contents.
- **Thread safety:** A single `KafkaProducer` instance is **thread-safe** and should be shared across threads (creating one per request is a classic anti-pattern).

---

## 2. Three Ways to Send a Message

| Style | Code | Throughput | Reliability / Error Handling |
|---|---|---|---|
| **Fire-and-forget** | `producer.send(record)` | Highest | Bad — silent data loss if broker rejects |
| **Synchronous** | `producer.send(record).get()` | Lowest (blocks per msg) | Simple, deterministic |
| **Async with Callback** *(Recommended)* | `producer.send(record, (meta, ex) -> ...)` | **High** (pipelined batches) | Good — handles failures & logs metadata |

> **Pitfall:** Do **not** perform blocking I/O or slow work inside the `Callback` — it executes on the producer's single `Sender` I/O thread and will stall all other sends!

---

## 3. What `RecordMetadata` Gives You

When the broker acknowledges a write, it returns:
- `topic()` — destination topic name
- `partition()` — assigned partition number
- `offset()` — unique sequential offset within that partition
- `timestamp()` — broker append time or record creation time

Always call `producer.flush()` or `producer.close()` (via `try-with-resources`) before JVM exit so buffered batches in `RecordAccumulator` aren't dropped.

---

## 4. How a `KafkaConsumer` Works Internally

Unlike RabbitMQ, Kafka consumers are **pull-based** — they call `poll(Duration)` in a loop:

- **Why pull instead of push?**
  - Consumers control their own rate (**natural backpressure**) — a slow DB service won't get flooded and OOM.
  - Consumers can easily batch records (e.g., bulk insert 500 rows into Postgres at once).
  - Replaying historical data is trivial.

### The Heartbeat & Poll Contract
Behind the scenes, `KafkaConsumer` maintains **two crucial timers**:
1. **`session.timeout.ms` / `heartbeat.interval.ms`:** Background heartbeat thread tells the Group Coordinator *"my JVM process is alive."*
2. **`max.poll.interval.ms` (default 5 min):** Measures time between consecutive `poll()` calls — tells the coordinator *"my processing loop isn't stuck."*

If *either* timer expires, the broker evicts the consumer and triggers a **rebalance**.

---

## 5. `auto.offset.reset`: `earliest` vs `latest` vs `none`

> **Common Interview Trap:** `auto.offset.reset` ONLY applies when there is **no valid committed offset** for the consumer group (e.g., brand-new `group.id`, or old offset expired past retention).

| Value | Behavior when no committed offset exists |
|---|---|
| `earliest` | Start reading from the **beginning** of each partition (offset 0 or oldest retained) |
| `latest` *(default)* | Skip existing messages; only read **new** messages arriving after subscription |
| `none` | Throw `NoOffsetForPartitionException` (strict — fail fast if offsets are missing) |

In [SimpleConsumer.java](SimpleConsumer.java), we used `earliest` so you immediately see the messages sent earlier by `SimpleProducer`. Once `hello-basic-group` commits offsets, restarting `SimpleConsumer` resumes from the **committed offset**, not offset 0!

---

## 6. Thread Safety & Graceful Shutdown (`wakeup()`)

- **`KafkaConsumer` is NOT thread-safe.** All `poll()`, `commit*()`, and `close()` calls must happen on the **same thread**.
- **The ONLY thread-safe method** is `consumer.wakeup()`. Calling it from a shutdown hook causes the active `poll()` to throw `WakeupException`, letting your `finally` block call `consumer.close()` cleanly.
- Why call `consumer.close()` cleanly? It commits final offsets and sends a `LeaveGroup` request immediately, avoiding waiting for `session.timeout.ms` before another consumer picks up its partitions.

---

## 7. Quick Self-Check / Interview Questions

1. **Should you share one `KafkaProducer` across threads? What about `KafkaConsumer`?**
   Share one `KafkaProducer` (thread-safe). **Never** share a `KafkaConsumer` across threads — run one consumer instance per thread (or decouple polling from worker pools carefully).
2. **If a consumer already committed offset 50 and you change `auto.offset.reset=earliest`, what happens on restart?**
   Nothing! It resumes at offset **50**. `auto.offset.reset` is ignored when a committed offset exists.
3. **Why shouldn't you block inside a Producer callback?**
   Callbacks run on the producer's single `Sender` network thread, stalling batching and acks for every partition.
4. **What's the difference between `session.timeout.ms` and `max.poll.interval.ms`?**
   `session.timeout.ms` detects a dead process (via background heartbeats); `max.poll.interval.ms` detects a stuck/slow processing loop between `poll()` calls.
