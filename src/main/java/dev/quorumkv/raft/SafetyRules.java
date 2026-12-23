package dev.quorumkv.raft;

/**
 * The decisions that make the system correct, gathered in one place.
 *
 * <p>Production always uses {@link #CORRECT}. Each method exists separately so a test can break exactly
 * one rule and prove the simulator notices (see {@code PlantedBugsTest}). A rule whose removal nobody
 * can detect is a rule nobody has tested.
 */
public class SafetyRules {
    public static final SafetyRules CORRECT = new SafetyRules();

    /**
     * Raft paper 5.4.2: a leader may only count replicas for entries of its own term. Older entries
     * commit indirectly; committing them directly can lose them again (figure 8).
     */
    public boolean leaderMayCommit(long entryTerm, long currentTerm) {
        return entryTerm == currentTerm;
    }

    /** Raft paper 5.4.1: only vote for a candidate whose log is at least as complete as ours. */
    public boolean candidateIsUpToDate(long theirTerm, long theirIndex, long ourTerm, long ourIndex) {
        return theirTerm > ourTerm || (theirTerm == ourTerm && theirIndex >= ourIndex);
    }

    /**
     * A follower may only commit entries this message verified against the leader's log. Anything
     * after {@code lastVerified} may be left over from a deposed leader.
     */
    public long followerCommit(long leaderCommit, long lastVerified, long lastIndex) {
        return Math.min(leaderCommit, lastVerified);
    }

    /** A deposed leader does not know it was deposed, so it must hear from a majority before reading. */
    public boolean readsConfirmLeadership() {
        return true;
    }

    /** A new leader's commit index can lag until it commits something in its own term. */
    public boolean readsWaitForCommitInTerm() {
        return true;
    }

    /** A vote must survive a restart or the node can vote twice in one term. */
    public boolean persistsVotes() {
        return true;
    }

    /** Data in the OS cache is not durable; acknowledging before fsync loses it on power failure. */
    public boolean syncsLogWrites() {
        return true;
    }

    /** A client that retries after a lost reply must not have its write applied twice. */
    public boolean deduplicatesRetries() {
        return true;
    }
}
