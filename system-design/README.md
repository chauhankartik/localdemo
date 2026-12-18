# System Design — General Concepts & Building Blocks

A separate, reusable reference module for foundational **distributed systems & backend engineering concepts** encountered while building our Kafka lab (and frequently tested in senior/Google-level system design interviews).

## Chapters

| # | Chapter | Where It Showed Up in This Repo | Runnable Code |
|---|---|---|---|
| **01** | [Binary Framing, Envelopes & Frames](01-binary-framing-and-envelopes/THEORY.md) | `ProducerBatch` wire encoding in Module 5 (`[4B keyLen][key][4B valLen][val][8B ts]`), Kafka headers, TCP transport | [BinaryFrameDemo.java](../src/main/java/com/practice/systemdesign/_01_binary_framing/BinaryFrameDemo.java) |
| **02** | [Leader–Follower (Master–Slave) Replication](02-leader-follower-replication/THEORY.md) | Kafka partition leader/ISR, High Watermark (`HW`), leader epochs, failover & split-brain fencing | [LeaderFollowerDemo.java](../src/main/java/com/practice/systemdesign/_02_leader_follower/LeaderFollowerDemo.java) |

## Planned Future Chapters (Add as You Encounter Them)
- **03 — Backpressure & Bounded Buffers** *(from `MiniRecordAccumulator` `buffer.memory` + `max.block.ms`)*
- **04 — Consistent Hashing vs Modulo Hashing** *(from `murmur2(key) % numPartitions` & partition resizing)*
- **05 — Idempotency & Deduplication** *(from `enable.idempotence` PID+seq & at-least-once consumers)*
- **06 — Write-Ahead Logs (WAL) & Append-Only Storage** *(from Kafka segments, OS page cache & zero-copy)*
- **07 — Retry, Backoff & Dead Letter Queues (DLQ)** *(from `OrderConsumerWithDLQ`)*
