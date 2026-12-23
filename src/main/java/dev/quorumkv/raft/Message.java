package dev.quorumkv.raft;

import java.util.List;

/** Everything one node can say to another. */
public sealed interface Message {
    long term();

    /** A pre-vote asks "would you vote for me?" without disturbing anyone's term. */
    record VoteRequest(long term, long lastIndex, long lastTerm, boolean preVote) implements Message {}

    record VoteResponse(long term, boolean granted, boolean preVote) implements Message {}

    /** Replicates entries; with no entries it is a heartbeat. {@code readRound} confirms leadership for reads. */
    record AppendRequest(long term, long prevIndex, long prevTerm, List<LogEntry> entries,
                         long commit, long readRound) implements Message {}

    /**
     * On success {@code matchIndex} is the last index known to equal the leader's log. On failure the
     * hint lets the leader skip a whole conflicting term instead of probing one entry at a time.
     */
    record AppendResponse(long term, boolean success, long prevIndex, long matchIndex,
                          long hintIndex, long hintTerm, long readRound) implements Message {}

    record SnapshotRequest(long term, Snapshot snapshot) implements Message {}

    record SnapshotResponse(long term, long matchIndex) implements Message {}
}
