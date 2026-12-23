package dev.quorumkv.raft;

/**
 * @param electionTicks     election timeouts are drawn from [electionTicks, 2 * electionTicks)
 * @param maxInflight       entries sent to a follower but not yet acknowledged
 * @param snapshotThreshold applied entries between snapshots
 * @param retainedEntries   entries kept behind a snapshot so a slightly slow follower avoids a full transfer
 */
public record RaftConfig(int electionTicks, int heartbeatTicks, int maxEntriesPerMessage, int maxBytesPerMessage,
                         int maxInflight, int snapshotThreshold, int retainedEntries) {
    public static final RaftConfig DEFAULT = new RaftConfig(25, 5, 1024, 1 << 20, 8192, 50_000, 5_000);
}
