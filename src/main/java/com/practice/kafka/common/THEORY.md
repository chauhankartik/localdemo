# Module 0 — Kafka Architecture, KRaft & Topics

> Pairs with: [KafkaConfig.java](KafkaConfig.java) · [TopicSetup.java](TopicSetup.java)

---

## 1. What Problem Does Kafka Solve?

Traditional message queues (RabbitMQ, ActiveMQ, SQS) are built for **task delivery**: once a consumer acknowledges a message, the broker **deletes** it.

Apache Kafka is a **distributed, append-only, immutable commit log**. Messages are persisted sequentially to disk and retained for a configured window (e.g., 7 days) or size limit — regardless of whether they've been read.

| Feature | Traditional Queue (e.g., RabbitMQ) | Apache Kafka |
|---|---|---|
| Delivery model | Push (broker pushes to consumer) | **Pull** (consumer polls at its own pace) |
| After consumption | Message is deleted | **Retained** until retention policy expires |
| Multiple consumers | Needs extra fanout exchanges | Native **Consumer Groups** (independent offsets) |
| Message replay | Not supported | **Supported** via `seek()` / offset reset |
| Throughput | Tens of thousands msg/sec | **Millions** of msg/sec (sequential disk I/O + zero-copy) |

---

## 2. Core Building Blocks

```mermaid
flowchart TB
    subgraph Cluster["Kafka Cluster (KRaft Mode)"]
        subgraph B1["Broker 1 (Leader for P0, Follower for P1)"]
            T_P0["orders-events / Partition 0<br/>[0][1][2][3][4] -> append"]
            T_P1F["orders-events / Partition 1 (Replica)"]
        end
        subgraph B2["Broker 2 (Leader for P1, Follower for P0)"]
            T_P1["orders-events / Partition 1<br/>[0][1][2] -> append"]
            T_P0F["orders-events / Partition 0 (Replica)"]
        end
    end
    CTRL["KRaft Controller Quorum<br/>(Metadata Log — No ZooKeeper!)"] -.-> B1
    CTRL -.-> B2
```

- **Broker:** A single Kafka server storing partitions and serving producer/consumer requests.
- **Topic:** A logical category/stream name (e.g., `orders-events`). Similar to a database table, except append-only.
- **Partition:** The unit of **parallelism, ordering, and storage**. Each topic is split into `N` ordered partitions (`0, 1, ..., N-1`).
- **Offset:** A monotonically increasing 64-bit integer (`0, 1, 2, ...`) uniquely identifying a record **within a single partition**.
- **Segment:** Internally, each partition is stored as a directory of append-only `.log` segment files + `.index` / `.timeindex` files for fast lookups and efficient deletion of old segments.
- **Replica & Leader:** Each partition has a **replication factor** (RF). One broker is the **Leader** (handles all reads/writes by default); the others are **Followers** that continuously replicate from the leader.
- **ISR (In-Sync Replicas):** The subset of replicas currently caught up with the leader (within `replica.lag.time.max.ms`).

---

## 3. Why Kafka Is So Fast

1. **Sequential Disk I/O:** Appending to the end of a file is orders of magnitude faster than random seeks — on modern disks, sequential writes rival memory throughput.
2. **OS Page Cache:** Kafka relies on the Linux kernel's page cache instead of caching megabytes of objects on the JVM heap (avoiding GC pauses).
3. **Zero-Copy (`sendfile`):** When serving consumers, Linux streams bytes directly from the page cache to the network socket without copying into JVM user space.
4. **Batching & Compression:** Producers and brokers work on compressed batches of records rather than single messages.

---

## 4. KRaft Mode (Why There Is No ZooKeeper)

Older Kafka (< 3.3) relied on **Apache ZooKeeper** for cluster metadata (broker registry, leader elections, topic configs). That meant two distributed systems to operate and slow controller failovers when metadata grew huge.

**KRaft (Kafka Raft Metadata Mode)** embeds a Raft consensus quorum directly inside Kafka brokers (`KAFKA_PROCESS_ROLES: broker,controller` in our [docker-compose.yml](../../../../../../docker-compose.yml)):
- Metadata is stored as an internal Kafka topic (`__cluster_metadata`).
- Simpler deployment (one system instead of two).
- Much faster failover and supports millions of partitions.

---

## 5. `AdminClient` & Explicit Topic Creation

In `docker-compose.yml`, we deliberately set:
```yaml
KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```

**Why?** In production, auto-creating topics causes subtle bugs:
- A typo in a producer topic name silently creates a brand-new garbage topic.
- Auto-created topics get default partition counts and replication factors instead of intentional settings.

Use `AdminClient` (as in [TopicSetup.java](TopicSetup.java)), Terraform, or GitOps tools to explicitly manage topic lifecycle.

### Common Topic Configs
| Config | Meaning |
|---|---|
| `num.partitions` | Parallelism ceiling (can **increase** later, **cannot decrease**!) |
| `replication.factor` | Fault tolerance (`RF=3` tolerates 2 broker failures) |
| `retention.ms` | How long old segments are kept (default: 7 days) |
| `cleanup.policy` | `delete` (time/size-based) or `compact` (keep latest value per key) |
| `min.insync.replicas` | Minimum ISR count required for `acks=all` writes to succeed |

---

## 6. Listeners Explained (Common Docker Gotcha!)

In [docker-compose.yml](../../../../../../docker-compose.yml), we configured **two** plaintext listeners:
- `EXTERNAL://localhost:9092` — advertised to Java apps running on your Ubuntu host.
- `INTERNAL://kafka:29092` — advertised to containers inside the Docker network (like `kafka-ui`).

**Why?** A Kafka client connects to the bootstrap address *only to fetch cluster metadata*, then reconnects to the **advertised listener** returned by the broker. If the broker advertised `kafka:29092` to your host JVM, your Java app would fail with `UnknownHostException: kafka`.

---

## 7. Quick Self-Check / Interview Questions

1. **Why can't you decrease a topic's partition count?**
   Existing keys, offsets, and consumers assume fixed partition IDs; reducing partitions would break ordering and orphan committed offsets.
2. **If a topic has `RF=3`, how many broker failures can it survive?**
   Up to **2** broker failures for reads (1 surviving replica), though for writes with `acks=all` and `min.insync.replicas=2` it can survive **1** broker failure.
3. **Why does Kafka avoid storing messages on the JVM heap?**
   To avoid GC overhead and leverage the OS page cache + `sendfile` zero-copy.
4. **What does `cleanup.policy=compact` do?**
   Log compaction retains only the **latest record for each key**, turning a topic into a changelog/key-value snapshot (used internally by `__consumer_offsets` and CDC pipelines).
