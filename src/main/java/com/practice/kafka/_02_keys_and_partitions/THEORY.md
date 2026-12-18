# Module 2 — Keys, Partitioning, Ordering & Rebalancing

> Pairs with: [KeyedProducer.java](KeyedProducer.java) · [PartitionAwareConsumer.java](PartitionAwareConsumer.java)

---

## 1. The Ordering Guarantee (Most Important Kafka Rule)

- Kafka guarantees strict message order **only within a single partition**.
- Kafka does **NOT** guarantee global ordering across multiple partitions of a topic.

If you need `ORDER_CREATED → ORDER_PAID → ORDER_SHIPPED` to be processed in order for `customerId = CUST-1`, you **must** give all three messages the same key (`"CUST-1"`).

---

## 2. How Kafka Chooses a Partition

```mermaid
flowchart TD
    R["ProducerRecord(topic, key, value)"] --> Q{"Is partition<br/>explicitly set?"}
    Q -- Yes --> P1["Use specified partition"]
    Q -- No --> K{"Is key null?"}
    K -- No --> H["murmur2(keyBytes) & 0x7fffffff<br/>% numPartitions"]
    K -- Yes --> S["Sticky Partitioner<br/>(sticks to 1 partition per batch,<br/>rotates after batch fills/lingers)"]
```

### Keyed Messages (`key != null`)
- Uses **murmur2** hash modulo partition count (`toPositive(murmur2(keyBytes)) % numPartitions`).
- **Deterministic:** Same key always maps to the same partition — **as long as the partition count does not change!**
- *(Warning: if you increase partitions from 3 → 6 later, `hash % 6` changes where keys land, temporarily breaking ordering for in-flight keys.)*

### Keyless Messages (`key == null`)
- Modern Kafka uses the **Sticky Partitioner** instead of round-robin.
- Why? Round-robin sends 1 message to each partition, creating lots of tiny batches. Sticky fills a **full batch** on one partition before rotating to the next — drastically improving throughput and latency!
- You literally saw this in our Module 1 test run: all 6 keyless messages from `SimpleProducer` landed consecutively in `partition=0`!

### Hot Partition Problem (Skew)
If 80% of traffic belongs to one huge key (e.g., a celebrity user or `"DEFAULT"` key), **one partition** receives 80% of the load while other partitions/consumers sit idle.
- **Mitigations:** Better key choice (e.g., `orderId` instead of `countryCode`), or **key salting** (`userId + "-" + random(0..K)`) when strict per-user order isn't required.

---

## 3. Consumer Groups & Partition Ownership

Within a single **Consumer Group**, every partition is assigned to **at most one consumer** at a time.

| Topic Partitions | Consumers in Group | Result |
|---|---|---|
| 3 | 1 (`C1`) | `C1` reads `[P0, P1, P2]` |
| 3 | 2 (`C1, C2`) | `C1` reads `[P0, P1]`, `C2` reads `[P2]` |
| 3 | 3 (`C1, C2, C3`) | `C1→P0`, `C2→P1`, `C3→P2` (max parallelism!) |
| 3 | 4 (`C1..C4`) | `C4` sits **IDLE**! |

> **Key rule:** Partition count is the **hard upper bound** on consumer parallelism inside a single group.
> *(Different consumer groups are independent — e.g., `email-service` and `analytics-service` both read ALL 3 partitions independently!)*

---

## 4. Rebalancing: Eager vs Cooperative Sticky

A **rebalance** happens whenever a consumer joins, leaves, crashes, or when topic partition counts change.

### Eager Rebalance (Legacy `RangeAssignor` / `RoundRobinAssignor`)
- **Stop-the-world:** *Every* consumer revokes *all* its partitions, pauses processing, and waits for a fresh assignment.
- Causes latency spikes in large consumer groups.

### Cooperative Sticky Rebalance (`CooperativeStickyAssignor` — used in [PartitionAwareConsumer.java](PartitionAwareConsumer.java))
- **Incremental:** Consumers **keep** partitions that don't need to move!
- Only the subset of partitions transferring to the new/remaining consumer are revoked and reassigned.
- Result: dramatically smaller pauses during rolling deployments and autoscaling.

### `ConsumerRebalanceListener`
Use it when you manage state or manual offsets:
- `onPartitionsRevoked(partitions)` — flush state and **commit offsets synchronously** before losing ownership (prevents duplicate reprocessing!).
- `onPartitionsAssigned(partitions)` — initialize per-partition state or seek if needed.

### Avoiding Unnecessary Rebalances (Production Tip)
- Set **`group.instance.id`** (**Static Group Membership**): during brief pod restarts (within `session.timeout.ms`), the broker holds the consumer's partitions without triggering a full rebalance!

---

## 5. How Many Partitions Should a Topic Have?

Rules of thumb:
- Start with `max(expected_peak_throughput / per_partition_throughput, desired_max_consumers)`.
- Roughly: a single partition easily handles ~10 MB/s+ write throughput.
- More partitions = more parallelism, **but** higher memory/file-handle usage, longer leader elections, and slightly higher end-to-end latency.
- Don't blindly create 1,000 partitions for a low-traffic topic — 3, 6, 12, or 24 is typical for most services.

---

## 6. Quick Self-Check / Interview Questions

1. **You have a topic with 6 partitions and deploy 10 consumer pods in the same group. How many pods actually process data?**
   **6** pods. The other **4** sit idle as hot standbys.
2. **Why did Kafka replace round-robin with the Sticky Partitioner for null keys?**
   To batch multiple records together per partition before rotating, reducing network requests and lowering tail latency.
3. **What happens to per-key ordering if you increase a topic from 3 to 6 partitions?**
   Because `murmur2(key) % numPartitions` changes, new messages for the same key may land on a different partition than older unread messages — briefly breaking ordering until old offsets drain.
4. **How do rolling Kubernetes deployments avoid constant rebalancing storms?**
   Use `CooperativeStickyAssignor` and **Static Group Membership** (`group.instance.id`).
