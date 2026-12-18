package com.practice.systemdesign._02_leader_follower;

import java.util.Comparator;
import java.util.List;

/**
 * Simplified external failover coordinator (analogous to KRaft Controller / ZooKeeper / Sentinel).
 *
 * Elects the most up-to-date ALIVE node by comparing (lastEpoch, lastOffset),
 * bumps epoch monotonically (fencing token), and re-points all alive followers.
 */
public class ClusterCoordinator {

    private final List<ReplicaNode> nodes;
    private long clusterEpoch = 0L;
    private ReplicaNode currentLeader;

    public ClusterCoordinator(List<ReplicaNode> nodes) {
        this.nodes = nodes;
    }

    public ReplicaNode electLeader() {
        ReplicaNode winner = nodes.stream()
                .filter(ReplicaNode::isAlive)
                .max(Comparator.comparingLong(ReplicaNode::lastEpoch)
                        .thenComparingLong(ReplicaNode::lastOffset))
                .orElseThrow(() -> new IllegalStateException("No alive nodes available for election!"));

        clusterEpoch++;
        winner.promoteToLeader(clusterEpoch);
        this.currentLeader = winner;

        for (ReplicaNode node : nodes) {
            if (node != winner && node.isAlive()) {
                node.followLeader(winner, clusterEpoch);
            }
        }
        return winner;
    }

    /** Reattaches a recovered node as a Follower of the current authoritative Leader. */
    public void rejoinAsFollower(ReplicaNode recoveredNode) {
        recoveredNode.recover();
        if (currentLeader != null && recoveredNode != currentLeader) {
            recoveredNode.followLeader(currentLeader, clusterEpoch);
            recoveredNode.syncFromLeader();
        }
    }

    public ReplicaNode currentLeader() {
        return currentLeader;
    }

    public long clusterEpoch() {
        return clusterEpoch;
    }

    public void printClusterState(String label) {
        System.out.println("  --- Cluster State (" + label + ") ---");
        for (ReplicaNode node : nodes) {
            System.out.println("    " + node.status());
        }
    }
}
