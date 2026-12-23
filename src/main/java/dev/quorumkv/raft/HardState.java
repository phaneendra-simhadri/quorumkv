package dev.quorumkv.raft;

/** The state Raft must never forget: forgetting a vote allows two leaders in one term. */
public record HardState(long term, int votedFor) {
    public static final int NOBODY = -1;
    public static final HardState INITIAL = new HardState(0, NOBODY);
}
