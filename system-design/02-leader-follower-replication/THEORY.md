# Chapter 02 — Leader–Follower (Master–Slave) Replication

> **Runnable Companion:** [LeaderFollowerDemo.java](../../src/main/java/com/practice/systemdesign/_02_leader_follower/LeaderFollowerDemo.java)  
> **Previous Chapter:** [Chapter 01 — Binary Framing, Envelopes & Frames](../01-binary-framing-and-envelopes/THEORY.md)

---

## 1. Why Replicate?

Single-node storage has two fatal limits:
1. **Availability:** If the machine dies, writes AND reads stop.
2. **Durability:** If its disk dies, data is gone forever.
3. **Read scaling:** One box can only serve so many concurrent reads.

**Leader–Follower (Master–Slave / Primary–Replica)** replication solves all three by designating **one Leader** to serialize all writes into an **ordered append-only log**, while **Followers** continuously copy that log in exact order.

```mermaid
flowchart LR
    C["Client"] -- "WRITE (key, val)" --> L["Leader (epoch=1)<br/>WAL: [0][1][2]  HW=1"]
    F1["Follower 1<br/>(lastOff=1)"] -- "FETCH(from=2, epoch=1)" --> L
    L -- "entries=[2], HW=1" --> F1
    F2["Follower 2<br/>(lastOff=0, lagging)"] -- "FETCH(from=1, epoch=1)" --> L
    L -- "entries=[1,2], HW=1" --> F2
    C -. "READ (committed <= HW)" .-> F1
```

---

## 2. Three Concepts Every Replica Must Track

| Concept | Meaning | Why It's Critical |
|---|---|---|
| **Offset (LSN)** | Monotonic integer `0, 1, 2, ...` assigned by the Leader on every write | Gives every node a single, unambiguous order of events |
| **Leader Epoch (Term / Fencing Token)** | Monotonic generation number (`1, 2, 3...`) incremented on **every** leader failover | Identifies which leader wrote an entry; **prevents split-brain** & enables exact log truncation |
| **High Watermark (HW)** | Highest offset confirmed replicated to the required quorum/ISR | **Safety boundary:** clients may ONLY read records `<= HW` so failover never erases acknowledged reads |

> **Core Invariant:** If a client ever reads an uncommitted record above `HW` and the leader crashes before replicating it, that data vanishes — violating durability!

---

## 3. Replication Modes: Speed vs Durability

| Mode | When Leader ACKs Client | Latency | Data Loss on Leader Crash? | Example |
|---|---|---|---|---|
| **Async** | Immediately after writing local WAL | Lowest | **Yes** (unreplicated tail lost) | Redis default, MySQL async |
| **Semi-Sync / ISR** | After `min.insync.replicas` (incl. leader) confirm | Medium | **No** (survives `minISR - 1` crashes) | **Kafka (`acks=all`, `minISR=2`)**, Postgres `synchronous_standby_names` |
| **Full Sync** | After **every** follower confirms | Highest (1 dead follower stalls writes!) | No | Rarely used in prod without ISR shrinking |

### Why ISR Shrinking Matters
In full-sync mode, **one** slow follower halts the entire cluster. With **ISR (In-Sync Replicas)**:
- Any follower that falls behind longer than `replica.lag.time.max.ms` is temporarily dropped from ISR.
- Writes continue as long as `ISR.size() >= minISR`.
- If `ISR.size() < minISR`, the leader **fails fast** (`NotEnoughReplicasException`) rather than accepting writes it can't safely replicate!

---

## 4. Push vs Pull Replication

| Aspect | Push (Leader sends to Followers) | Pull (Followers fetch from Leader) |
|---|---|---|
| Backpressure | Hard — fast leader can overwhelm slow followers | **Natural** — follower requests only what it can handle |
| Crash recovery | Leader must track every follower's retry state | **Trivial** — follower just calls `FETCH(lastOffset + 1)` |
| Used by | MySQL (semi-sync stream), Redis | **Kafka**, Raft (RPC/heartbeat), etcd |

---

## 5. Failure Modes: Divergence, Truncation & Split-Brain

### A. Uncommitted Tail & Log Truncation
1. Leader `N1 (epoch=1)` appends `off=3 ("ghost-write")` locally and **crashes before replicating it**.
2. Coordinator promotes Follower `N2 (epoch=2)` whose last offset is `2`.
3. Client writes `off=3 ("real-write", epoch=2)` to `N2` — it replicates cleanly.
4. `N1` recovers and tries to rejoin `N2`. Because `N1`'s entry at `off=3` has `epoch=1 != 2`, `N1` **truncates from `off=3`** and pulls `N2`'s authoritative `off=3 (epoch=2)`!

```mermaid
flowchart LR
    subgraph Before["When N1 (old leader) recovers"]
        N1B["N1: [0:e1] [1:e1] [2:e1] [3:e1 ❌]"]
        N2B["N2 (Leader e2): [0:e1] [1:e1] [2:e1] [3:e2 ✅]"]
    end
    subgraph After["After truncation + catch-up"]
        N1A["N1: [0:e1] [1:e1] [2:e1] [3:e2 ✅]"]
    end
    Before --> After
```

### B. Split-Brain & Fencing Tokens
Suppose `N1 (epoch=1)` doesn't crash — it **freezes in a 10-second GC pause** (or network partition).
1. Coordinator thinks `N1` is dead and promotes `N2 (epoch=2)`.
2. `N1` wakes up still believing it is Leader (`epoch=1`)!
3. Two nodes now think they are Leader (**Split-Brain**)!

**How Epoch Fencing Prevents Corruption:**
- Every node persists `highestSeenEpoch`.
- Any write or replication RPC carrying `epoch < highestSeenEpoch` is **immediately rejected** with a `StaleEpochException`!
- As soon as `N1` learns `epoch=2` exists, it **demotes itself to Follower** and truncates any diverged entries.

*(In production without an external coordinator, **Raft** solves election safety by requiring a **strict majority quorum** — `f + 1` out of `2f + 1` nodes — so two partitions can never both elect a leader!)*

---

## 6. Read Consistency Pitfalls When Reading From Followers

Scaling reads by routing them to followers introduces **replication lag** anomalies:

| Anomaly | What the User Sees | Fix |
|---|---|---|
| **Read-Your-Writes** | User updates profile, refreshes page, sees *old* profile from lagging follower | Route that user's reads to Leader for a few seconds, OR pass `minOffset` |
| **Monotonic Reads** | Refresh 1 hits caught-up `F1 (off=10)`, Refresh 2 hits lagging `F2 (off=8)` — time appears to go *backward*! | Pin user session to one replica (sticky routing) |
| **Stale / Dirty Reads** | Reading an uncommitted entry above `HW` | Only serve reads `<= highWatermark` |

---

## 7. Real-World Systems Comparison

| System | Leader Term | Replication Mechanism | Consistency Default |
|---|---|---|---|
| **Apache Kafka** | `leaderEpoch` | Pull (`FetchRequest`) + ISR + HW | `acks=all` + `min.insync.replicas` (strong per partition) |
| **PostgreSQL** | Timeline ID (`tli`) | Streaming WAL (LSN) | Async (configurable `synchronous_commit`) |
| **MySQL** | GTID / binlog pos | Binlog dump thread | Async or semi-sync plugin |
| **Redis Sentinel** | Config epoch | Async stream + PSYNC | **Async** (acknowledged writes can be lost on failover!) |
| **Raft (etcd, CockroachDB)** | `term` | Quorum (`majority`) AppendEntries | **Linearizable** |

---

## 8. System Design Interview Q&A

1. **Why must clients never read offsets above the High Watermark (`HW`)?**
   Entries above `HW` are not yet replicated to the required quorum/ISR; if the leader crashes, those entries disappear during failover, causing inconsistent/phantom reads.
2. **How do you prevent a zombie old leader from corrupting data after a GC pause?**
   Stamp every write and RPC with a monotonic **fencing token (`epoch` / `term`)**. Followers and storage reject any request with `epoch < highestSeenEpoch`.
3. **Why choose `QUORUM_SYNC` (`minISR=2`, `RF=3`) over full synchronous replication?**
   With full sync, *one* dead follower stops all writes. With `minISR=2` and ISR shrinking, the cluster tolerates 1 node failure with zero write downtime and zero data loss.
4. **What happens if a follower goes offline for a week and the leader already deleted old WAL segments?**
   Incremental `FETCH` fails (`offsetOutOfRange`). The leader sends a **point-in-time Snapshot** first, then the follower resumes incremental `FETCH` from `snapshotOffset + 1`.
5. **In Leader–Follower replication, how do you guarantee Read-Your-Writes?**
   Return `writeOffset` to the client; subsequent reads pass `minOffset = writeOffset` (follower waits briefly or routes to Leader until `localOffset >= writeOffset`), or simply read from Leader for recently-updated entities.
