package dev.quorumkv.raft;

/** One slot in the replicated log. Empty data marks the no-op a new leader writes. */
public record LogEntry(long index, long term, byte[] data) {
    public static final byte[] NOOP = new byte[0];

    public boolean isNoop() {
        return data.length == 0;
    }
}
