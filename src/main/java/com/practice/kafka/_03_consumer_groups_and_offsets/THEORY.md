# Module 3 — Offsets, Delivery Semantics & Message Replay

> Pairs with: [ManualCommitConsumer.java](ManualCommitConsumer.java) · [OffsetSeekDemo.java](OffsetSeekDemo.java)

---

## 1. Where Are Offsets Stored?

Kafka stores every consumer group's committed offset in a special internal, **log-compacted** topic named **`__consumer_offsets`** (with 50 partitions by default).

- Key: `(group.id, topic, partition)`
- Value: `offset` + metadata + timestamp

> **Subtle distinction:**
> - **Current Offset:** The position of the *next* record the consumer has fetched in memory via `poll()`.
> - **Committed Offset:** The position *persisted* to `__consumer_offsets` — where a restarted/rebalanced consumer resumes from.
> - **Log-End Offset (LEO):** The offset of the *latest* message written to that partition.
> - **Consumer Lag:** `LEO - Committed Offset` (the #1 metric to monitor in production!).

```mermaid
flowchart LR
    subgraph P["Topic Partition Log"]
        direction LR
        O0["0"] --- O1["1"] --- O2["2 (committed)"] --- O3["3"] --- O4["4 (current/polled)"] --- O5["5"] --- O6["6 (LEO-1)"]
    end
    Note["Lag = LEO (7) - Committed (2) = 5 messages behind"]
```

---

## 2. Auto Commit vs Manual Commit

### `enable.auto.commit = true` (default)
Kafka automatically commits the highest offset returned by the *previous* `poll()` every `auto.commit.interval.ms` (5s).

**Two dangerous failure modes:**
1. **Data loss:** You poll offsets 0..9, auto-commit fires after 5s committing 9, then your app crashes at record 3 → records 4..9 are **never processed**.
2. **Duplicates:** You process 0..9, crash *before* the 5s timer fires → on restart, 0..9 are reprocessed.

### `enable.auto.commit = false` (Production Standard — [ManualCommitConsumer.java](ManualCommitConsumer.java))
You control **exactly** when an offset is committed:
- Process all records in the batch first.
- Persist DB changes / downstream calls.
- **Only then** commit the offset!

### `commitAsync()` vs `commitSync()`

| Method | Blocking? | Retries on transient error? | Best Used |
|---|---|---|---|
| `commitAsync()` | No | **No** *(retrying could overwrite a newer offset!)* | Inside the main `poll()` loop for high throughput |
| `commitSync()` | Yes | **Yes** | Before `close()` (shutdown) and in `onPartitionsRevoked()` |

> **Why doesn't `commitAsync()` retry?** Suppose commit A (offset 100) fails transiently, commit B (offset 200) succeeds, and then a retry of A overwrites 200 back to 100 → massive duplicate replay!

---

## 3. Delivery Semantics (Classic Interview Question)

### 1. At-Most-Once (0 or 1 times — *may lose data*)
- Commit offset **before** processing (or `enable.auto.commit=true` with short interval).
- If the consumer crashes mid-processing, the message is lost forever.
- Use case: non-critical metrics, logs where slight loss is acceptable.

### 2. At-Least-Once (1 or more times — *no data loss, may duplicate*)
- Process first, **then** `commitSync()` / `commitAsync()` (what [ManualCommitConsumer.java](ManualCommitConsumer.java) implements).
- If the consumer crashes after DB write but before commit, the message is redelivered.
- **Production default!** Pair with **idempotent consumers**:
  - Use a unique `eventId` / `orderId` with a DB `UNIQUE` constraint (`INSERT ... ON CONFLICT DO NOTHING`), or
  - Make state transitions idempotent (`SET status = 'PAID' WHERE id = ?` instead of `balance = balance + 10`).

### 3. Exactly-Once Semantics / EOS (1 time — *complex, end-to-end*)
- For **Producer → Broker**: `enable.idempotence=true` prevents duplicates on retries within a partition.
- For **Consume → Transform → Produce (Kafka-to-Kafka)**: Kafka **Transactions** (`transactional.id` + `sendOffsetsToTransaction()`) + consumers configured with `isolation.level=read_committed`.
- For **Kafka → External DB**: Kafka transactions cannot span Postgres/MySQL directly! Use the **Transactional Outbox** pattern or idempotent upserts / store `(offset, business data)` in the *same* DB transaction.

---

## 4. Replay & Manual Assignment (`assign()` + `seek()`)

As shown in [OffsetSeekDemo.java](OffsetSeekDemo.java):
- `subscribe()` → **dynamic** partition assignment managed by a Consumer Group (triggers rebalancing).
- `assign()` → **manual** partition assignment (no group coordinator, no rebalancing!).
- Once assigned (or after `subscribe()` completes assignment), you can call:
  - `seek(topicPartition, offset)` — jump to an exact offset
  - `seekToBeginning(partitions)` — replay from oldest retained record
  - `seekToEnd(partitions)` — skip to tail (only new records)
  - `offsetsForTimes(...)` — jump to a specific **wall-clock timestamp** (e.g., "replay everything since yesterday 14:00 UTC"!).

*(You cannot mix `subscribe()` and `assign()` on the same `KafkaConsumer` instance.)*

---

## 5. Quick Self-Check / Interview Questions

1. **What is consumer lag, and how can you reduce a growing lag?**
   `LEO - committed offset`. Reduce it by: optimizing per-record processing (batch DB writes), scaling consumers up to the partition count, increasing `max.poll.records`, or adding partitions (if already at max consumers).
2. **Why is "commit after processing + idempotent consumer" preferred over true EOS for Kafka → Postgres?**
   Kafka transactions can't participate in an external Postgres commit; atomic DB upsert using a unique event key gives effective exactly-once results with far less complexity and latency.
3. **If you commit offset `42`, which offset will the consumer read next on restart?**
   Offset **`42`**! Always commit `lastProcessedRecord.offset() + 1` (Kafka's no-arg `commitSync()` does this automatically for you).
4. **Why shouldn't `commitAsync()` retry automatically on failure?**
   An older retry arriving after a newer successful commit would move the committed offset *backward*, causing duplicate reprocessing.
