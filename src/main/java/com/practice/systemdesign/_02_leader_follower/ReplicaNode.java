package com.practice.systemdesign._02_leader_follower;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Represents a single node in a Leader–Follower (Master–Slave) cluster.
 *
 * Implements:
 * - Leader append path (ASYNC vs QUORUM_SYNC with minInSyncReplicas)
 * - Pull-based replication RPC: fetch(followerId, followerLastOffset, followerLastEpoch)
 * - Epoch fencing (rejects stale leaders & updates highestSeenEpoch)
 * - Automatic log truncation when a recovered old leader has a diverged uncommitted tail
 * - Committed-only reads (<= highWatermark)
 */
public class ReplicaNode {

    public enum Role {
        LEADER,
        FOLLOWER
    }

    private final String nodeId;
    private final ReplicatedLog log = new ReplicatedLog();
    private final int minInSyncReplicas;

    private volatile Role role = Role.FOLLOWER;
    private volatile long currentEpoch = 0L;
    private volatile long highestSeenEpoch = 0L;
    private volatile ReplicaNode leaderRef;
    private volatile boolean alive = true;

    // Leader-side tracking of each follower's latest confirmed offset (for HW calculation & ISR)
    private final Map<String, Long> followerAckedOffsets = new ConcurrentHashMap<>();

    public ReplicaNode(String nodeId, int minInSyncReplicas) {
        this.nodeId = nodeId;
        this.minInSyncReplicas = minInSyncReplicas;
    }

    public synchronized void promoteToLeader(long newEpoch) {
        if (newEpoch <= highestSeenEpoch) {
            throw new IllegalStateException(
                    nodeId + ": cannot promote with stale epoch " + newEpoch + " (highest=" + highestSeenEpoch + ")");
        }
        this.role = Role.LEADER;
        this.currentEpoch = newEpoch;
        this.highestSeenEpoch = newEpoch;
        this.leaderRef = this;
        this.followerAckedOffsets.clear();
        System.out.printf("  [PROMOTE] %s became LEADER (epoch=%d, lastOff=%d, lastEpoch=%d)%n",
                nodeId, newEpoch, log.lastOffset(), log.lastEpoch());
    }

    public synchronized void followLeader(ReplicaNode newLeader, long newEpoch) {
        if (newEpoch < highestSeenEpoch) {
            return;
        }
        this.role = Role.FOLLOWER;
        this.currentEpoch = newEpoch;
        this.highestSeenEpoch = newEpoch;
        this.leaderRef = newLeader;
    }

    /**
     * Client write path (Leader only).
     * Rejects writes if crashed, not leader, fenced, or (in QUORUM_SYNC) insufficient replicas confirm.
     */
    public WriteResult clientWrite(String key, String value, ReplicationMode mode, List<ReplicaNode> allFollowers) {
        if (!alive) {
            return WriteResult.rejected(nodeId + " is DOWN");
        }
        if (role != Role.LEADER) {
            return WriteResult.rejected(nodeId + " is FOLLOWER (not leader)");
        }
        if (currentEpoch < highestSeenEpoch) {
            role = Role.FOLLOWER;
            return WriteResult.rejected(nodeId + " is FENCED (stale epoch=" + currentEpoch
                    + " < highestSeen=" + highestSeenEpoch + ")");
        }

        // 1. Append to Leader's local WAL stamped with currentEpoch
        LogEntry entry = log.append(currentEpoch, key, value);

        if (mode == ReplicationMode.ASYNC) {
            // Respond immediately before followers pull — HW does NOT advance yet!
            return WriteResult.accepted(entry.offset(), currentEpoch, log.highWatermark(), 1);
        }

        // 2. QUORUM_SYNC (semi-sync ISR): wait for alive followers to pull up to entry.offset()
        int acks = 1; // Leader counts as 1 ack
        if (allFollowers != null) {
            for (ReplicaNode follower : allFollowers) {
                if (follower == this || !follower.isAlive()) {
                    continue;
                }
                boolean synced = follower.syncFromLeader();
                if (synced && follower.lastOffset() >= entry.offset()) {
                    followerAckedOffsets.put(follower.nodeId(), entry.offset());
                    acks++;
                }
            }
        }

        if (acks < minInSyncReplicas) {
            // Reject client ACK — entry remains uncommitted above HW (cannot be read!).
            return WriteResult.rejected(
                    "Not enough in-sync replicas for off=" + entry.offset()
                            + " (acks=" + acks + " < minISR=" + minInSyncReplicas + ")");
        }

        // 3. Replicated to enough nodes -> advance High Watermark and notify followers
        log.advanceHighWatermark(entry.offset());
        if (allFollowers != null) {
            for (ReplicaNode follower : allFollowers) {
                if (follower != this && follower.isAlive()) {
                    follower.syncFromLeader(); // propagate updated HW cleanly
                }
            }
        }
        return WriteResult.accepted(entry.offset(), currentEpoch, log.highWatermark(), acks);
    }

    /**
     * Simulates a zombie leader trying to push/accept a write while carrying a stale epoch.
     * Demonstrates epoch fencing when a node wakes up after a GC pause or network partition.
     */
    public String observeEpoch(long incomingEpoch) {
        if (incomingEpoch > highestSeenEpoch) {
            highestSeenEpoch = incomingEpoch;
            if (role == Role.LEADER && currentEpoch < highestSeenEpoch) {
                role = Role.FOLLOWER;
                return nodeId + " detected higher epoch=" + incomingEpoch + " -> SELF-DEMOTED to FOLLOWER";
            }
        }
        return nodeId + " epoch=" + currentEpoch + " (highestSeen=" + highestSeenEpoch + ")";
    }

    /**
     * Pull-based Fetch RPC served by the Leader to a Follower.
     * Handles:
     * - Fencing stale-epoch followers/callers
     * - Detecting log divergence when an old leader rejoins after crash
     */
    public FetchResponse fetch(String followerId,
                               long followerEpoch,
                               long followerLastOffset,
                               long followerLastEpoch) {
        if (!alive) {
            return FetchResponse.error("Leader " + nodeId + " is DOWN");
        }
        if (role != Role.LEADER) {
            return FetchResponse.error(nodeId + " is no longer LEADER (current role=" + role + ")");
        }
        if (followerEpoch > highestSeenEpoch) {
            // Self-fence! Someone newer exists in the cluster.
            highestSeenEpoch = followerEpoch;
            role = Role.FOLLOWER;
            return FetchResponse.error("Leader " + nodeId + " FENCED by higher epoch=" + followerEpoch);
        }

        // Check if follower's last entry matches the Leader's log at that offset
        if (followerLastOffset >= 0) {
            if (followerLastOffset > log.lastOffset()) {
                // Follower has extra uncommitted entries beyond leader's tail -> truncate!
                return FetchResponse.truncateFrom(log.nextOffset(), currentEpoch, log.highWatermark());
            }
            long leaderEpochAtFollowerLast = log.epochAt(followerLastOffset);
            if (leaderEpochAtFollowerLast != followerLastEpoch) {
                // Diverged entry (same offset, different epoch) -> walk back to truncation point
                return FetchResponse.truncateFrom(followerLastOffset, currentEpoch, log.highWatermark());
            }
        }

        // Track acked offset for HW updates
        followerAckedOffsets.put(followerId, followerLastOffset);

        long fetchFrom = followerLastOffset + 1;
        List<LogEntry> batch = log.readFrom(fetchFrom, 64);

        // In async mode too, once (minInSyncReplicas - 1) followers catch up, advance HW!
        recomputeHighWatermark();

        return FetchResponse.data(batch, currentEpoch, log.highWatermark());
    }

    /** One pull-based replication cycle on a Follower. */
    public boolean syncFromLeader() {
        ReplicaNode leader = this.leaderRef;
        if (!alive || role != Role.FOLLOWER || leader == null || leader == this) {
            return false;
        }

        FetchResponse resp = leader.fetch(nodeId, highestSeenEpoch, log.lastOffset(), log.lastEpoch());
        if (resp.error != null) {
            return false;
        }

        highestSeenEpoch = Math.max(highestSeenEpoch, resp.leaderEpoch);
        currentEpoch = Math.max(currentEpoch, resp.leaderEpoch);

        while (resp.requiresTruncation) {
            int removed = log.truncateFrom(resp.truncateFromOffset);
            System.out.printf("  [TRUNCATE] %s removed %d diverged uncommitted entry(ies) from off=%d%n",
                    nodeId, removed, resp.truncateFromOffset);
            // Retry fetch until the follower's tail matches the Leader's (offset, epoch)
            resp = leader.fetch(nodeId, highestSeenEpoch, log.lastOffset(), log.lastEpoch());
            if (resp.error != null) {
                return false;
            }
        }

        if (!resp.entries.isEmpty()) {
            log.appendReplicated(resp.entries);
            // Report new offset immediately so Leader can advance HW if ready
            leader.recordFollowerAck(nodeId, log.lastOffset());
        }
        log.advanceHighWatermark(resp.highWatermark);
        return true;
    }

    private void recordFollowerAck(String followerId, long ackedOffset) {
        followerAckedOffsets.merge(followerId, ackedOffset, Math::max);
        recomputeHighWatermark();
    }

    private void recomputeHighWatermark() {
        if (minInSyncReplicas <= 1) {
            log.advanceHighWatermark(log.lastOffset());
            return;
        }
        List<Long> allOffsets = new ArrayList<>();
        allOffsets.add(log.lastOffset()); // leader itself
        allOffsets.addAll(followerAckedOffsets.values());
        allOffsets.sort(Collections.reverseOrder());

        if (allOffsets.size() >= minInSyncReplicas) {
            long hwCandidate = allOffsets.get(minInSyncReplicas - 1);
            log.advanceHighWatermark(hwCandidate);
        }
    }

    public String readCommitted(String key) {
        return log.readCommitted(key);
    }

    public void crash() {
        this.alive = false;
        System.out.printf("  [CRASH] %s went DOWN (lastOff=%d, lastEpoch=%d, HW=%d)%n",
                nodeId, log.lastOffset(), log.lastEpoch(), log.highWatermark());
    }

    public void recover() {
        this.alive = true;
        System.out.printf("  [RECOVER] %s came back UP (role=%s, epoch=%d, lastOff=%d, lastEpoch=%d)%n",
                nodeId, role, currentEpoch, log.lastOffset(), log.lastEpoch());
    }

    public String nodeId() {
        return nodeId;
    }

    public Role role() {
        return role;
    }

    public long currentEpoch() {
        return currentEpoch;
    }

    public long highestSeenEpoch() {
        return highestSeenEpoch;
    }

    public long lastOffset() {
        return log.lastOffset();
    }

    public long lastEpoch() {
        return log.lastEpoch();
    }

    public long highWatermark() {
        return log.highWatermark();
    }

    public boolean isAlive() {
        return alive;
    }

    public String status() {
        return String.format("%s(%s, alive=%s, e=%d, maxE=%d, %s)",
                nodeId, role, alive, currentEpoch, highestSeenEpoch, log.snapshotSummary());
    }

    public static final class WriteResult {
        public final boolean success;
        public final long offset;
        public final long epoch;
        public final long highWatermark;
        public final int acks;
        public final String error;

        private WriteResult(boolean success, long offset, long epoch, long hw, int acks, String error) {
            this.success = success;
            this.offset = offset;
            this.epoch = epoch;
            this.highWatermark = hw;
            this.acks = acks;
            this.error = error;
        }

        static WriteResult accepted(long offset, long epoch, long hw, int acks) {
            return new WriteResult(true, offset, epoch, hw, acks, null);
        }

        static WriteResult rejected(String error) {
            return new WriteResult(false, -1, -1, -1, 0, error);
        }

        @Override
        public String toString() {
            return success
                    ? String.format("ACK{off=%d, e=%d, HW=%d, acks=%d}", offset, epoch, highWatermark, acks)
                    : String.format("REJECTED{%s}", error);
        }
    }

    public static final class FetchResponse {
        public final boolean requiresTruncation;
        public final long truncateFromOffset;
        public final List<LogEntry> entries;
        public final long leaderEpoch;
        public final long highWatermark;
        public final String error;

        private FetchResponse(boolean truncate,
                              long truncateFrom,
                              List<LogEntry> entries,
                              long leaderEpoch,
                              long hw,
                              String error) {
            this.requiresTruncation = truncate;
            this.truncateFromOffset = truncateFrom;
            this.entries = entries;
            this.leaderEpoch = leaderEpoch;
            this.highWatermark = hw;
            this.error = error;
        }

        static FetchResponse data(List<LogEntry> entries, long leaderEpoch, long hw) {
            return new FetchResponse(false, -1, entries, leaderEpoch, hw, null);
        }

        static FetchResponse truncateFrom(long fromOffset, long leaderEpoch, long hw) {
            return new FetchResponse(true, fromOffset, Collections.emptyList(), leaderEpoch, hw, null);
        }

        static FetchResponse error(String msg) {
            return new FetchResponse(false, -1, Collections.emptyList(), -1, -1, msg);
        }
    }
}
