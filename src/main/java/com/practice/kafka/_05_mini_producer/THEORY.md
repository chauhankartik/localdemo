# Module 5 — Building a Mini Kafka Producer (Serialization + RecordAccumulator)

> Pairs with: [MiniKafkaProducer.java](MiniKafkaProducer.java) · [MiniRecordAccumulator.java](MiniRecordAccumulator.java) · [ProducerBatch.java](ProducerBatch.java) · [MiniProducerDemo.java](MiniProducerDemo.java)

---

## 1. Why Build This From Scratch?

When you call `kafkaProducer.send(record)`, it looks like a simple method call — yet real Kafka hits **millions of messages/sec** because it does **not** make one network request per record.

This module implements the exact internal architecture of Apache Kafka's `KafkaProducer` (pure Java 11, no `kafka-clients` classes used internally):

```mermaid
flowchart LR
    T1["App Thread 1"] --> P["MiniKafkaProducer.send()"]
    T2["App Thread 2"] --> P
    P --> S["1. MiniSerializer<br/>(K, V -> byte[])"]
    S --> PT["2. MiniPartitioner<br/>(murmur2 / Sticky)"]
    PT --> ACC["3. MiniRecordAccumulator<br/>Map&lt;TopicPartition, Deque&lt;ProducerBatch&gt;&gt;"]
    ACC -- "batch.size hit OR<br/>linger.ms expired OR flush()" --> SND["4. Single Sender Thread"]
    SND --> TR["BatchTransport<br/>(Broker / Simulated Broker)"]
    TR -- "ACK (baseOffset)" --> CB["Complete Futures & Callbacks"]
```

---

## 2. Real Kafka Class Mapping

| Real Apache Kafka Class | Our Mini Implementation | Responsibility |
|---|---|---|
| `Serializer<T>` | [MiniSerializer.java](MiniSerializer.java) | Convert Java objects → raw `byte[]` |
| `DefaultPartitioner` | [MiniPartitioner.java](MiniPartitioner.java) | Explicit partition, `murmur2(key) % N`, or sticky for null keys |
| `ProducerRecord<K, V>` | [MiniProducerRecord.java](MiniProducerRecord.java) | Immutable input message |
| `RecordMetadata` | [MiniRecordMetadata.java](MiniRecordMetadata.java) | Topic, partition, offset, serialized byte sizes |
| `Callback` | [MiniCallback.java](MiniCallback.java) | Async completion hook (runs on Sender thread!) |
| `ProducerBatch` | [ProducerBatch.java](ProducerBatch.java) | Binary framed batch + pending futures/callbacks |
| `RecordAccumulator` + `BufferPool` | [MiniRecordAccumulator.java](MiniRecordAccumulator.java) | Per-partition deques, fine-grained locking, memory backpressure |
| `KafkaProducer` + `Sender` | [MiniKafkaProducer.java](MiniKafkaProducer.java) | Pipeline orchestrator + single background I/O thread |

---

## 3. Binary Framing Inside `ProducerBatch`

Each appended record is encoded into a raw byte stream with fixed-size length headers (simplified version of Kafka's `RecordBatch` v2):

```
+--------------+-----------+--------------+-------------+----------------+
| keyLen (4 B) | keyBytes  | valLen (4 B) | valueBytes  | timestamp (8 B)|
+--------------+-----------+--------------+-------------+----------------+
```

- `keyLen = -1` encodes a `null` key (so `null` and `""` empty string are unambiguously distinct!).
- `valLen = -1` encodes a `null` value (known as a **tombstone** in Kafka log compaction!).
- Total batch size tracked = sum of encoded record bytes (including the 16-byte header overhead per record).

---

## 4. Concurrency Design (Key Interview Topic!)

Real Kafka supports **hundreds of app threads** calling `send()` concurrently while keeping lock contention near zero:

1. **Fine-grained per-partition locking:**
   Instead of one giant `synchronized` lock around the entire accumulator map, we use:
   ```java
   ConcurrentMap<TopicPartition, Deque<ProducerBatch>> batches
   ```
   and `synchronized (deque)` **only** for the target partition. Threads writing to partition 0 and partition 1 never block each other!
2. **Memory Backpressure (`buffer.memory` + `max.block.ms`):**
   If the Sender falls behind (slow broker), memory cannot grow unboundedly and OOM the JVM.
   App threads reserve `estimatedBytes` before appending; if `usedMemory + needed > bufferMemory`, the thread blocks on `memoryLock.wait(...)` until the Sender finishes a batch and frees memory — or throws `TimeoutException` after `max.block.ms`.
3. **Single `Sender` thread:**
   One background thread drains ready batches, sends them, assigns offsets (`baseOffset + indexInBatch`), completes every record's `CompletableFuture` and `Callback`, and releases memory back to the pool.
4. **Oversized records:**
   If a single record is larger than `batch.size` (e.g., 2 KB record with `batch.size = 512 B`), Kafka allocates a dedicated batch sized to that record and marks it immediately full (unless it exceeds `max.request.size` / `buffer.memory`).

---

## 5. When Does a Batch Get Flushed?

A `ProducerBatch` leaves `MiniRecordAccumulator` when **any** of these 4 conditions becomes true:

1. **Full (`batch.size`):** Next record won't fit (or batch reached capacity) → woke up immediately.
2. **Linger expired (`linger.ms`):** `now - batch.createdAtMs >= lingerMs` → coalesces sparse traffic without stalling forever.
3. **Explicit `flush()`:** User forces all currently buffered batches out immediately.
4. **Shutdown (`close()`):** Marks producer closed, flushes all remaining batches, and stops the Sender thread cleanly.

> **Classic trade-off:**
> - `linger.ms = 0` → lowest latency per message, smaller batches, more network RPCs.
> - `linger.ms = 5..20 ms` → slightly higher latency, **much larger batches**, better compression, dramatically higher throughput.

---

## 6. Quick Self-Check / Interview Questions

1. **Why is `KafkaProducer.send()` fast even when called from 50 threads?**
   Serialization and partitioning happen lock-free on the caller thread, and the accumulator locks **only the target partition's `Deque`**, batching records in memory for a single background `Sender` thread.
2. **What happens if `buffer.memory` fills up while the broker is down?**
   App threads calling `send()` block up to `max.block.ms`, then throw `TimeoutException` (explicit backpressure instead of `OutOfMemoryError`).
3. **Why must `Callback` execution be non-blocking?**
   Callbacks execute on the single `Sender` thread — blocking inside a callback stalls batch drains and ACKs for every partition.
4. **How do `null` keys differ from `""` empty keys in binary framing?**
   `null` is encoded with length `-1` (0 bytes follow); `""` is encoded with length `0` (0 bytes follow).
5. **In Kafka, when is memory freed from `BufferPool`?**
   Only **after** the broker responds (or retries exhaust), because the producer must keep the serialized batch bytes around in case it needs to retry!
