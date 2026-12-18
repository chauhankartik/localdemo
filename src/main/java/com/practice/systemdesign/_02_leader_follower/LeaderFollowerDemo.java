package com.practice.systemdesign._02_leader_follower;

import java.util.Arrays;
import java.util.List;

/**
 * Runnable companion to system-design/02-leader-follower-replication/THEORY.md.
 *
 * Demonstrates 4 foundational Leader–Follower (Master–Slave) behaviors:
 *   1. ASYNC vs QUORUM_SYNC replication + High Watermark (HW) visibility invariant
 *   2. Follower failures & minISR enforcement (fail fast instead of risking data loss)
 *   3. Leader crash, automatic failover & epoch-based log truncation of uncommitted writes
 *   4. Split-brain prevention via monotonic epoch fencing (zombie leader self-demotes!)
 */
public class LeaderFollowerDemo {

    public static void main(String[] args) {
        demo1AsyncVsSyncAndHighWatermark();
        System.out.println();
        demo2MinIsrEnforcement();
        System.out.println();
        demo3FailoverAndLogTruncation();
        System.out.println();
        demo4SplitBrainFencing();
    }

    private static void demo1AsyncVsSyncAndHighWatermark() {
        System.out.println("=== DEMO 1: ASYNC vs QUORUM_SYNC & High Watermark (HW) ===");
        ReplicaNode n1 = new ReplicaNode("N1", 2);
        ReplicaNode n2 = new ReplicaNode("N2", 2);
        ReplicaNode n3 = new ReplicaNode("N3", 2);
        List<ReplicaNode> cluster = Arrays.asList(n1, n2, n3);
        ClusterCoordinator coordinator = new ClusterCoordinator(cluster);

        ReplicaNode leader = coordinator.electLeader();

        // Write 1 (ASYNC): returns immediately BEFORE followers replicate -> HW stays -1!
        ReplicaNode.WriteResult r1 = leader.clientWrite("user:1", "alice", ReplicationMode.ASYNC, cluster);
        System.out.println("  ASYNC write -> " + r1);
        System.out.println("  readCommitted('user:1') BEFORE followers pull: " + leader.readCommitted("user:1"));

        // Followers pull -> HW advances to 0 -> value becomes visible!
        n2.syncFromLeader();
        n3.syncFromLeader();
        System.out.println("  readCommitted('user:1') AFTER followers pull:  " + leader.readCommitted("user:1")
                + " (HW=" + leader.highWatermark() + ")");

        // Write 2 (QUORUM_SYNC, minISR=2): waits for follower ack -> HW advances immediately!
        ReplicaNode.WriteResult r2 = leader.clientWrite("user:2", "bob", ReplicationMode.QUORUM_SYNC, cluster);
        System.out.println("  QUORUM_SYNC write -> " + r2);
        System.out.println("  readCommitted('user:2') immediately after ACK: " + leader.readCommitted("user:2"));
    }

    private static void demo2MinIsrEnforcement() {
        System.out.println("=== DEMO 2: Follower Failures & minISR=2 Protection ===");
        ReplicaNode n1 = new ReplicaNode("N1", 2);
        ReplicaNode n2 = new ReplicaNode("N2", 2);
        ReplicaNode n3 = new ReplicaNode("N3", 2);
        List<ReplicaNode> cluster = Arrays.asList(n1, n2, n3);
        ClusterCoordinator coordinator = new ClusterCoordinator(cluster);
        ReplicaNode leader = coordinator.electLeader();

        // Kill 1 follower (N3): Leader + N2 = 2 alive replicas -> still meets minISR=2!
        n3.crash();
        System.out.println("  Write with 2/3 alive -> "
                + leader.clientWrite("k1", "v1", ReplicationMode.QUORUM_SYNC, cluster));

        // Kill 2nd follower (N2): only Leader left (1 < minISR=2) -> MUST reject!
        n2.crash();
        System.out.println("  Write with 1/3 alive -> "
                + leader.clientWrite("k2", "v2", ReplicationMode.QUORUM_SYNC, cluster));
        System.out.println("  readCommitted('k2') on leader (must be null!): " + leader.readCommitted("k2"));
    }

    private static void demo3FailoverAndLogTruncation() {
        System.out.println("=== DEMO 3: Leader Crash, Failover & Diverged Log Truncation ===");
        ReplicaNode n1 = new ReplicaNode("N1", 2);
        ReplicaNode n2 = new ReplicaNode("N2", 2);
        ReplicaNode n3 = new ReplicaNode("N3", 2);
        List<ReplicaNode> cluster = Arrays.asList(n1, n2, n3);
        ClusterCoordinator coordinator = new ClusterCoordinator(cluster);

        ReplicaNode oldLeader = coordinator.electLeader(); // epoch 1
        oldLeader.clientWrite("order:1", "CREATED", ReplicationMode.QUORUM_SYNC, cluster);
        oldLeader.clientWrite("order:1", "PAID", ReplicationMode.QUORUM_SYNC, cluster);

        // Old leader accepts an ASYNC write (off=2, epoch=1) then CRASHES before replicating it!
        System.out.println("  Unreplicated ASYNC write on N1 -> "
                + oldLeader.clientWrite("order:1", "GHOST_SHIPPED", ReplicationMode.ASYNC, cluster));
        oldLeader.crash();

        // Coordinator promotes N2 (epoch=2); N2 only has offsets [0, 1]
        ReplicaNode newLeader = coordinator.electLeader();
        System.out.println("  Authoritative write on N2 (epoch=2) -> "
                + newLeader.clientWrite("order:1", "REAL_SHIPPED", ReplicationMode.QUORUM_SYNC, cluster));

        // N1 recovers and rejoins as a follower -> detects epoch mismatch at off=2 -> TRUNCATES!
        coordinator.rejoinAsFollower(oldLeader);
        coordinator.printClusterState("After N1 recovery & truncation");
        System.out.println("  Consistent committed read on N1: " + oldLeader.readCommitted("order:1"));
        System.out.println("  Consistent committed read on N2: " + newLeader.readCommitted("order:1"));
    }

    private static void demo4SplitBrainFencing() {
        System.out.println("=== DEMO 4: Split-Brain Prevention via Epoch Fencing ===");
        ReplicaNode n1 = new ReplicaNode("N1", 2);
        ReplicaNode n2 = new ReplicaNode("N2", 2);
        ReplicaNode n3 = new ReplicaNode("N3", 2);
        List<ReplicaNode> cluster = Arrays.asList(n1, n2, n3);
        ClusterCoordinator coordinator = new ClusterCoordinator(cluster);

        // N1 becomes Leader (epoch=1)
        ReplicaNode zombieN1 = coordinator.electLeader();
        zombieN1.clientWrite("acct:1", "100", ReplicationMode.QUORUM_SYNC, cluster);

        // Simulate GC pause: coordinator declares N1 unreachable and elects N2 (epoch=2)
        zombieN1.crash();
        ReplicaNode newLeaderN2 = coordinator.electLeader();
        newLeaderN2.clientWrite("acct:1", "200", ReplicationMode.QUORUM_SYNC, cluster);

        // Zombie N1 wakes up STILL believing it is LEADER (epoch=1)!
        zombieN1.recover();
        System.out.println("  Zombie N1 role before learning epoch=2: " + zombieN1.role()
                + " (epoch=" + zombieN1.currentEpoch() + ")");

        // N1 sees higher epoch=2 from cluster heartbeat/RPC -> IMMEDIATELY self-demotes!
        System.out.println("  " + zombieN1.observeEpoch(newLeaderN2.currentEpoch()));

        // Client accidentally sends write to zombie N1 -> REJECTED!
        System.out.println("  Stale write sent to zombie N1 -> "
                + zombieN1.clientWrite("acct:1", "999_STALE", ReplicationMode.QUORUM_SYNC, cluster));
        System.out.println("  Authoritative write on N2       -> "
                + newLeaderN2.clientWrite("acct:1", "250", ReplicationMode.QUORUM_SYNC, cluster));
    }
}
