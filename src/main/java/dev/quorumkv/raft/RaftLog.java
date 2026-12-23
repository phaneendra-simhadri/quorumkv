package dev.quorumkv.raft;

import java.util.ArrayList;
import java.util.List;

/** In-memory log. Entries at or below {@code baseIndex} have been compacted away. */
final class RaftLog {
    private long baseIndex;
    private long baseTerm;
    private ArrayList<LogEntry> entries;

    RaftLog(long baseIndex, long baseTerm, List<LogEntry> entries) {
        this.baseIndex = baseIndex;
        this.baseTerm = baseTerm;
        this.entries = new ArrayList<>(entries);
    }

    long baseIndex() {
        return baseIndex;
    }

    long lastIndex() {
        return baseIndex + entries.size();
    }

    long lastTerm() {
        return entries.isEmpty() ? baseTerm : entries.getLast().term();
    }

    /** Term at {@code index}, or -1 if it is compacted or past the end. */
    long term(long index) {
        if (index == baseIndex) return baseTerm;
        if (index < baseIndex || index > lastIndex()) return -1;
        return entries.get((int) (index - baseIndex - 1)).term();
    }

    void append(LogEntry entry) {
        if (entry.index() != lastIndex() + 1) {
            throw new IllegalStateException("gap in log: " + entry.index() + " after " + lastIndex());
        }
        entries.add(entry);
    }

    void truncateFrom(long index) {
        entries.subList((int) (index - baseIndex - 1), entries.size()).clear();
    }

    /** Copies entries starting at {@code from}, stopping at either limit but always including one. */
    List<LogEntry> slice(long from, int maxEntries, long maxBytes) {
        int start = (int) (from - baseIndex - 1);
        List<LogEntry> out = new ArrayList<>(Math.min(maxEntries, Math.max(0, entries.size() - start)));
        long bytes = 0;
        for (int i = start; i < entries.size() && out.size() < maxEntries; i++) {
            LogEntry e = entries.get(i);
            bytes += e.data().length;
            if (!out.isEmpty() && bytes > maxBytes) break;
            out.add(e);
        }
        return out;
    }

    void compactTo(long index) {
        if (index <= baseIndex) return;
        long term = term(index);
        entries = new ArrayList<>(entries.subList((int) (index - baseIndex), entries.size()));
        baseIndex = index;
        baseTerm = term;
    }

    void resetTo(long index, long term) {
        entries = new ArrayList<>();
        baseIndex = index;
        baseTerm = term;
    }
}
