# Module 4 — Production Reliability, JSON & Dead Letter Queues

> Pairs with: [OrderEvent.java](OrderEvent.java) · [ReliableOrderProducer.java](ReliableOrderProducer.java) · [OrderConsumerWithDLQ.java](OrderConsumerWithDLQ.java)

---

## 1. Producer Durability: `acks`, `ISR`, and `min.insync.replicas`

When a producer writes to a partition leader, **`acks`** controls when the broker responds "OK":

| `acks` | Who confirms before reply? | Durability | Latency |
|---|---|---|---|
| `0` | Nobody (fire-and-forget over TCP) | Very low (can silently lose data) | Lowest |
| `1` | Leader broker only | Medium (lost if leader dies before followers replicate) | Low |
| `all` (`-1`) | Leader + **all In-Sync Replicas (ISR)** | **Highest** | Slightly higher |

### Crucial Combo: `acks=all` + `min.insync.replicas=2` (with `RF=3`)
- If `acks=all` *alone* is set and 2 followers die, ISR shrinks to just the leader (`ISR=1`) → writes still succeed to 1 broker!
- Setting **`min.insync.replicas=2`** forces the broker to reject writes (`NotEnoughReplicasException`) unless at least **2** replicas confirm — preventing single-broker data loss during outages.
- *(Note: in our single-broker local Docker lab, `RF=1` so `min.insync.replicas=1`.)*

---

## 2. Idempotent Producer (`enable.idempotence = true`)

**Problem without idempotence:**
1. Producer sends message M → Leader writes M to disk.
2. Network drops *before* the ACK reaches the producer.
3. Producer retries M → Leader writes M **a second time** → duplicate! (And with `max.in.flight.requests > 1`, retries can also **reorder** messages!)

**How `enable.idempotence = true` solves it (default since Kafka 3.0):**
- Each producer gets a unique **Producer ID (PID)** from the broker.
- Every batch gets a monotonically increasing **Sequence Number** per partition.
- The broker tracks `(PID, partition) → lastSeqNum`:
  - If `seq == lastSeq + 1`: append and advance.
  - If `seq <= lastSeq`: **already written** — silently return ACK without duplicating!
- Guarantees **exactly-once, strictly ordered** delivery per partition per producer session, even with `retries = Integer.MAX_VALUE` and `max.in.flight.requests.per.connection <= 5`.

---

## 3. High-Throughput Tuning (Batching & Compression)

In [ReliableOrderProducer.java](ReliableOrderProducer.java), notice these three configs work **together**:

- **`batch.size`** (default 16 KB; we used 32 KB): max bytes buffered per partition batch.
- **`linger.ms`** (default 0; we used 20 ms): wait briefly for more records to accumulate into the current batch instead of firing immediately.
- **`compression.type`** (`none`, `gzip`, `snappy`, `lz4`, `zstd`): compresses an entire **batch** at once (far higher compression ratio than compressing 1 small JSON record at a time!).

| Codec | Compression Ratio | CPU Cost | Typical Use |
|---|---|---|---|
| `none` | 1x | None | Already-compressed binary payloads |
| `lz4` | Good | **Lowest** | Ultra-low latency / high throughput |
| `snappy` | Good | Very low | Balanced industry default |
| `zstd` | **Best** | Low-Medium | Best storage/bandwidth savings (Kafka 2.1+) |
| `gzip` | High | Higher | Broad compatibility, zero native libs |

---

## 4. Record Headers & Metadata

Kafka records carry optional key-value **Headers** (`record.headers().add(...)`) — similar to HTTP headers:
- Ideal for metadata you don't want buried inside the payload: `traceId`, `correlationId`, `source`, `event-version`, `retry-count`, or DLQ error diagnostics.
- Distributed tracing (OpenTelemetry) and routing layers can inspect headers **without deserializing the value**.

---

## 5. Poison Pills, Retries & the Dead Letter Queue (DLQ) Pattern

A **poison pill** is a message that fails every time a consumer processes it (e.g., corrupt JSON, missing field, invalid business rule like `amount = -10.0`).

If you simply throw an exception and skip committing the offset:
- The consumer retries that same message **forever**.
- **All healthy messages behind it on that partition are completely blocked!**

```mermaid
flowchart LR
    T["orders-events"] --> C["OrderConsumer"]
    C -- "Valid" --> DB["Process / Save to DB"]
    C -- "Transient error<br/>(DB timeout)" --> R["Retry Topic (optional)<br/>orders-retry-1"]
    R --> C
    C -- "Permanent error / Poison Pill<br/>(or max retries exceeded)" --> DLQ["orders-dlq<br/>(+ error headers)"]
    DLQ --> Alert["Alerting / Manual Replay Tool"]
```

### Key Rules for DLQ Design
1. **Distinguish transient vs permanent errors:** Network/DB blip → retry with backoff. Bad schema / invalid amount → straight to DLQ.
2. **Synchronously confirm DLQ write before committing source offset:** Notice in [OrderConsumerWithDLQ.java](OrderConsumerWithDLQ.java) we called `dlqProducer.send(dlqRecord).get()` so we *never* drop a failed record if the DLQ write itself fails.
3. **Preserve full context in headers:** Attach `original-topic`, `original-partition`, `original-offset`, `error-reason` (and stack trace / timestamp in prod) so engineers can inspect and replay later.
4. **Always monitor DLQ depth** — a silent DLQ becomes a graveyard of lost business events!

---

## 6. Serialization: JSON vs Avro vs Protobuf

| Format | Schema Enforcement | Payload Size | Schema Evolution | Best When |
|---|---|---|---|---|
| **JSON** *(used here)* | None by default | Large (field names repeated) | Fragile | Learning, low-volume, human readability |
| **Avro** | Strong (Schema Registry) | Very small (binary) | **Excellent** (backward/forward) | High-volume JVM / data pipelines |
| **Protobuf** | Strong (`.proto` + Registry) | Very small (binary) | **Excellent** | Polyglot microservices (gRPC/Go/Java) |

In production, teams typically pair **Avro or Protobuf** with a **Schema Registry** (storing a tiny 5-byte schema ID in each message) so incompatible schema changes fail at *producer/CI time*, not as poison pills in consumers.

---

## 7. Quick Self-Check / Interview Questions

1. **Why is `acks=all` alone NOT enough to prevent data loss?**
   If all followers fall out of sync, the ISR drops to just the leader (`1` broker). You also need **`min.insync.replicas=2`** (with `RF=3`) so writes fail fast instead of landing on only one broker.
2. **What happens if a consumer hits a poison pill and never commits?**
   It enters an infinite retry loop on that offset and completely stalls processing for the entire partition (growing lag).
3. **How does `enable.idempotence=true` prevent duplicates on retry?**
   The broker deduplicates retries using `(Producer ID, partition, sequence number)` stored in the partition log.
4. **When should you commit the original offset when forwarding a bad message to a DLQ?**
   Only **after** the DLQ broker acknowledges the write (`send().get()`), ensuring at-least-once safety for failed records too.
