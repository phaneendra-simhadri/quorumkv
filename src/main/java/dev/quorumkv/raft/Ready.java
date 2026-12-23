package dev.quorumkv.raft;

import java.util.List;

/**
 * Work the core wants done. The driver must follow this order: persist snapshot, hard state and
 * entries; only then send messages; only then apply committed entries and answer reads.
 * Sending first would let a node promise something it can forget in a crash.
 *
 * @param hardState null when unchanged
 * @param snapshot  null unless a leader's snapshot replaces local state
 */
public record Ready(HardState hardState, Snapshot snapshot, List<LogEntry> entries, List<Envelope> messages,
                    List<LogEntry> committed, List<ReadReady> reads, List<Long> failedReads) {

    public record Envelope(int to, Message message) {}

    /** Read {@code id} is linearizable once everything up to {@code index} is applied. */
    public record ReadReady(long id, long index) {}

    public boolean isEmpty() {
        return hardState == null && snapshot == null && entries.isEmpty() && messages.isEmpty()
                && committed.isEmpty() && reads.isEmpty() && failedReads.isEmpty();
    }
}
