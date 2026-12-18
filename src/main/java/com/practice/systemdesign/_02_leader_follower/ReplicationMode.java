package com.practice.systemdesign._02_leader_follower;

/**
 * Leader write acknowledgement strategy.
 */
public enum ReplicationMode {
    /** ACK client immediately after appending to leader's local WAL (fast, may lose tail on crash). */
    ASYNC,
    /** ACK client only after minInSyncReplicas (including leader) hold the entry (Kafka acks=all + minISR). */
    QUORUM_SYNC
}
