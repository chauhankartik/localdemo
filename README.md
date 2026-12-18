# Apache Kafka for Java Developers — Local Practice Lab

Zero local Kafka installation required! Everything runs via **Docker Compose** (single-node Apache Kafka **3.9.0** in **KRaft mode**, no ZooKeeper) plus a visual **Kafka UI** at `http://localhost:8080`.

The Java project uses the pure **`kafka-clients` 3.9.0** API and targets **Java 11** (compatible with both Ubuntu's default OpenJDK 11 and IntelliJ's JDK 20).

---

## Architecture

```mermaid
flowchart LR
    P["Java Producer<br/>(localhost:9092)"] --> B["Kafka Broker 3.9.0<br/>(KRaft, no ZooKeeper)"]
    subgraph B["Kafka Broker (Docker)"]
        T0["Partition 0: [0, 1, 2...]"]
        T1["Partition 1: [0, 1, 2...]"]
        T2["Partition 2: [0, 1, 2...]"]
    end
    T0 --> C1["Consumer 1<br/>(Group A)"]
    T1 --> C2["Consumer 2<br/>(Group A)"]
    T2 --> C2
    UI["Kafka UI<br/>(localhost:8080)"] -. "kafka:29092" .-> B
```

- Your Java apps connect to `localhost:9092` (`EXTERNAL` listener).
- Kafka UI connects to `kafka:29092` (`INTERNAL` listener inside Docker).

---

## Quick Start

### 1. Start Kafka + Kafka UI

```bash
cd /home/chauhan/Desktop/Google/localpractice
docker compose up -d
```

Check health (wait ~10–15 seconds until `healthy`):

```bash
docker compose ps
```

Open Kafka UI in your browser: `http://localhost:8080`

### 2. Create the Practice Topics (3 partitions each)

> **Theory:** [Module 0 — Kafka Architecture, KRaft, Topics & AdminClient](src/main/java/com/practice/kafka/common/THEORY.md)

You can run any class from **IntelliJ IDEA** (open/reload `pom.xml` as a Maven project and click ▶️) **or** from the terminal using the included Maven Wrapper (`./mvnw` — no global Maven install needed!):

```bash
./mvnw -q compile exec:java -Dexec.mainClass="com.practice.kafka.common.TopicSetup"
```

This creates:
- `hello-kafka` (3 partitions, replication factor 1)
- `orders-events` (3 partitions, replication factor 1)
- `orders-dlq` (3 partitions, replication factor 1)

---

## Step-by-Step Learning Path

### Module 1 — Basics (`_01_basics`)
> **Theory:** [Module 1 — Producers & Consumers Fundamentals](src/main/java/com/practice/kafka/_01_basics/THEORY.md)

Understand serializers, `send()` (sync vs async callback), `RecordMetadata`, `poll()` loop, `auto.offset.reset`, and graceful shutdown via `wakeup()`.

```bash
# Terminal 1: Produce 6 messages
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._01_basics.SimpleProducer"

# Terminal 2: Consume from earliest offset (Ctrl+C to stop)
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._01_basics.SimpleConsumer"
```

**Experiment:** Stop `SimpleConsumer`, run `SimpleProducer` again, and restart `SimpleConsumer`. Notice it only reads the *new* messages because Kafka saved the group's committed offset!

---

### Module 2 — Keys, Partitions & Rebalancing (`_02_keys_and_partitions`)
> **Theory:** [Module 2 — Keys, Partitioning, Ordering & Rebalancing](src/main/java/com/practice/kafka/_02_keys_and_partitions/THEORY.md)

Learn why Kafka guarantees ordering **per partition** (not per topic), how keys hash to partitions, and how consumer groups rebalance partitions automatically.

```bash
# Terminal 1: Consumer instance 1
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._02_keys_and_partitions.PartitionAwareConsumer" -Dexec.args="C1"

# Terminal 2: Consumer instance 2 (watch C1 & C2 rebalance partitions!)
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._02_keys_and_partitions.PartitionAwareConsumer" -Dexec.args="C2"

# Terminal 3: Send keyed events for user-A..user-D
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._02_keys_and_partitions.KeyedProducer"
```

**Experiment:**
- Notice every event for `user-A` lands on the **exact same partition** every time.
- Try starting a 3rd (`C3`) and 4th (`C4`) consumer. Since there are 3 partitions, `C4` sits idle!

---

### Module 3 — Offsets & Message Replay (`_03_consumer_groups_and_offsets`)
> **Theory:** [Module 3 — Offsets, Delivery Semantics & Message Replay](src/main/java/com/practice/kafka/_03_consumer_groups_and_offsets/THEORY.md)

Learn how manual offset commits prevent silent data loss, and how Kafka's append-only log lets you rewind and replay history.

```bash
# Manual commit consumer (at-least-once delivery)
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._03_consumer_groups_and_offsets.ManualCommitConsumer"

# Replay partition 0 starting from offset 0 (no consumer group needed!)
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._03_consumer_groups_and_offsets.OffsetSeekDemo" -Dexec.args="0 0"
```

---

### Module 4 — Production Reliability, JSON & DLQ (`_04_reliability_and_json`)
> **Theory:** [Module 4 — Production Reliability, JSON & Dead Letter Queues](src/main/java/com/practice/kafka/_04_reliability_and_json/THEORY.md)

See real-world patterns: `acks=all`, `enable.idempotence=true`, gzip compression, batching (`linger.ms`), custom headers, JSON payloads with Jackson, and Dead Letter Queue (DLQ) routing for poison pills.

```bash
# 1. Produce 3 valid orders + 1 negative-amount order + 1 corrupt JSON poison pill
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._04_reliability_and_json.ReliableOrderProducer"

# 2. Consume orders; invalid ones go to 'orders-dlq' with diagnostic headers!
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._04_reliability_and_json.OrderConsumerWithDLQ"
```

Open Kafka UI (`http://localhost:8080`) → **Topics** → `orders-dlq` → **Messages** to inspect the failed payloads and their `original-topic`, `original-partition`, `original-offset`, and `error-reason` headers!

---

### Module 5 — Build a Mini Kafka Producer from Scratch (`_05_mini_producer`)
> **Theory:** [Module 5 — Building a Mini Kafka Producer (Serialization + RecordAccumulator)](src/main/java/com/practice/kafka/_05_mini_producer/THEORY.md)

Pure Java 11 implementation of Kafka's internal producer pipeline: `MiniSerializer`, `MiniPartitioner` (exact Kafka `murmur2` + Sticky Partitioner), binary-framed `ProducerBatch`, thread-safe `MiniRecordAccumulator` with per-partition locking and `buffer.memory` backpressure, and a single background `Sender` thread.

```bash
# Self-contained demo (works with or without Docker running!)
./mvnw -q exec:java -Dexec.mainClass="com.practice.kafka._05_mini_producer.MiniProducerDemo"
```

---

## System Design — General Topics Module

Cross-cutting backend & distributed systems concepts encountered in this lab live in a dedicated folder:

- [system-design/README.md](system-design/README.md) — General System Design index
  - **Chapter 01:** [Binary Framing, Envelopes & Frames](system-design/01-binary-framing-and-envelopes/THEORY.md) · [BinaryFrameDemo.java](src/main/java/com/practice/systemdesign/_01_binary_framing/BinaryFrameDemo.java)
  - **Chapter 02:** [Leader–Follower (Master–Slave) Replication](system-design/02-leader-follower-replication/THEORY.md) · [LeaderFollowerDemo.java](src/main/java/com/practice/systemdesign/_02_leader_follower/LeaderFollowerDemo.java)

---

## Custom Terminal Module (`com.practice.terminal`)

> **Theory:** [Custom Terminal — How a Terminal Works & Build One](src/main/java/com/practice/terminal/THEORY.md)

Pure Java 11 implementation of all 4 layers of a real Unix terminal: `LineDiscipline` (`COOKED` vs `RAW` mode, echo, backspace, `Ctrl+C`/`Ctrl+D`), streaming VT100 `AnsiParser` state machine, `ScreenBuffer` cell grid + scrollback, `CommandParser` (quotes, `$VAR`, `$?`, `~`, pipes, redirects), `MiniShell`, and an interactive `CustomTerminal` with raw-mode editing, history, and `Tab` completion.

```bash
# Self-contained 4-layer walkthrough (works anywhere, including IntelliJ)
./mvnw -q compile exec:java -Dexec.mainClass="com.practice.terminal.TerminalDemo"

# Launch the interactive custom terminal (use a real terminal for arrow keys & Tab)
./mvnw -q compile exec:java -Dexec.mainClass="com.practice.terminal.CustomTerminal"
```

---

## Handy Kafka CLI Cheat Sheet (via Docker)

You don't need Kafka installed locally — run the CLI tools right inside the container:

```bash
# List topics
docker exec -it local-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --list

# Describe a topic (partitions, leaders, replicas, ISR)
docker exec -it local-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --describe --topic orders-events

# List consumer groups
docker exec -it local-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:29092 --list

# Check consumer group offsets & LAG
docker exec -it local-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:29092 --describe --group order-processor-group

# Read messages from DLQ using console consumer
docker exec -it local-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic orders-dlq \
  --from-beginning --property print.headers=true --property print.key=true
```

---

## Key Concepts to Master (Interview Cheat Sheet)

1. **Ordering guarantee:** Strictly ordered **only within a single partition**. Use a business key (e.g., `customerId`, `orderId`) to preserve per-entity order.
2. **Delivery semantics:**
   - *At-most-once:* Commit offset before processing (risk: data loss on crash).
   - *At-least-once:* Commit offset after processing (risk: duplicates → make consumers idempotent!).
   - *Exactly-once (EOS):* Idempotent producer (`enable.idempotence=true`) + Kafka Transactions (`isolation.level=read_committed`) for read-process-write pipelines.
3. **Producer durability:** `acks=all` + `min.insync.replicas=2` (in prod with 3 brokers) + `enable.idempotence=true`.
4. **Max consumer parallelism:** Limited by the topic's **partition count**. Extra consumers in the same group remain idle.
5. **Rebalancing pitfalls:** If processing a batch takes longer than `max.poll.interval.ms`, the broker assumes the consumer died and triggers a rebalance. Tune `max.poll.records` and use `CooperativeStickyAssignor`.
6. **Poison pills & DLQ:** Never let one unparseable message block a partition forever — route unrecoverable failures to a DLQ topic with original metadata + error reason headers, then commit the offset.

---

## Cleanup

Stop containers (keeps data):
```bash
docker compose down
```

Stop containers **and wipe all Kafka data/topics**:
```bash
docker compose down -v
```
