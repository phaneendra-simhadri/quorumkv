package dev.quorumkv.server;

import dev.quorumkv.kv.Command;
import dev.quorumkv.kv.KvStore;
import dev.quorumkv.kv.Reply;
import dev.quorumkv.kv.Reply.Status;
import dev.quorumkv.raft.LogEntry;
import dev.quorumkv.raft.Message;
import dev.quorumkv.raft.RaftConfig;
import dev.quorumkv.raft.RaftNode;
import dev.quorumkv.raft.Ready;
import dev.quorumkv.raft.HardState;
import dev.quorumkv.raft.SafetyRules;
import dev.quorumkv.raft.Snapshot;
import dev.quorumkv.storage.Disk;
import dev.quorumkv.storage.Wal;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * One node: consensus, log and state machine wired together. Single-threaded and free of sockets and
 * clocks, so production and the simulator run exactly this code.
 *
 * <p>Inputs only queue work. {@link #flush} does it, and everything queued since the previous flush
 * shares one fsync and one round of messages.
 */
public final class Replica implements AutoCloseable {
    public interface Outbound {
        void send(int to, Message message);
    }

    /** Lets the simulator compare what each replica applies. */
    public interface ApplyListener {
        void applied(LogEntry entry);

        void installed(Snapshot snapshot);
    }

    private record PendingWrite(long term, Consumer<Reply> callback) {}

    private record PendingRead(String key, Consumer<Reply> callback) {}

    private final RaftConfig config;
    private final SafetyRules rules;
    private final Outbound outbound;
    private final ApplyListener listener;
    private final Wal wal;
    private final RaftNode raft;
    private final KvStore store;
    private final TreeMap<Long, PendingWrite> writes = new TreeMap<>();
    private final Map<Long, PendingRead> reads = new HashMap<>();
    private long nextReadId;
    private long appliedIndex;

    public Replica(int id, List<Integer> members, RaftConfig config, SafetyRules rules, Disk disk, Random random,
                   Outbound outbound, ApplyListener listener) throws IOException {
        this.config = config;
        this.rules = rules;
        this.outbound = outbound;
        this.listener = listener;
        this.wal = Wal.open(disk, rules.syncsLogWrites());
        Wal.Recovered r = wal.takeRecovered();
        this.store = new KvStore(rules.deduplicatesRetries());
        store.restore(r.snapshot().data());
        this.appliedIndex = r.snapshot().index();
        this.raft = new RaftNode(id, members, config, rules, random, r.hardState(), r.snapshot(), r.entries());
    }

    public void tick() {
        raft.tick();
    }

    public void receive(int from, Message message) {
        raft.step(from, message);
    }

    public void write(Command command, Consumer<Reply> callback) {
        long index = raft.propose(command.encode());
        if (index < 0) callback.accept(notLeader());
        else writes.put(index, new PendingWrite(raft.term(), callback));
    }

    /** Linearizable read: sees every write acknowledged before it started. */
    public void read(String key, Consumer<Reply> callback) {
        long readId = nextReadId++;
        if (raft.requestRead(readId)) reads.put(readId, new PendingRead(key, callback));
        else callback.accept(notLeader());
    }

    /** Reads this replica's copy with no freshness guarantee. */
    public Reply readLocal(String key) {
        String value = store.get(key);
        return Reply.of(value == null ? Status.NOT_FOUND : Status.OK, value);
    }

    /** Persist, then send, then apply. A failure here must stop the node: its disk state is unknown. */
    public void flush() throws IOException {
        for (Ready ready = raft.ready(); !ready.isEmpty(); ready = raft.ready()) {
            if (ready.snapshot() != null) {
                wal.installSnapshot(ready.snapshot(), persistable(raft.hardState()), List.of());
                store.restore(ready.snapshot().data());
                appliedIndex = ready.snapshot().index();
                listener.installed(ready.snapshot());
            }
            if (ready.hardState() != null || !ready.entries().isEmpty()) {
                wal.append(persistable(ready.hardState()), ready.entries());
            }
            for (Ready.Envelope e : ready.messages()) outbound.send(e.to(), e.message());
            for (LogEntry entry : ready.committed()) apply(entry);
            for (Ready.ReadReady read : ready.reads()) {
                PendingRead pending = reads.remove(read.id());
                pending.callback().accept(readLocal(pending.key()));
            }
            for (long id : ready.failedReads()) reads.remove(id).callback().accept(notLeader());
            if (raft.role() != RaftNode.Role.LEADER && !writes.isEmpty()) abandonWrites();
            if (appliedIndex - raft.snapshotIndex() >= config.snapshotThreshold()) takeSnapshot();
        }
    }

    private void apply(LogEntry entry) {
        Reply reply = entry.isNoop() ? null : store.apply(Command.decode(entry.data()));
        appliedIndex = entry.index();
        listener.applied(entry);
        PendingWrite pending = writes.remove(entry.index());
        if (pending == null) return;
        // A different term means another leader's entry took this slot, so ours was lost.
        pending.callback().accept(pending.term() == entry.term() ? reply : unknown());
    }

    /** After losing leadership our entries may still commit or may vanish; only a retry can tell. */
    private void abandonWrites() {
        for (PendingWrite pending : writes.values()) pending.callback().accept(unknown());
        writes.clear();
    }

    private void takeSnapshot() throws IOException {
        Snapshot snapshot = new Snapshot(appliedIndex, raft.termAt(appliedIndex), store.serialize());
        wal.installSnapshot(snapshot, persistable(raft.hardState()), raft.entriesFrom(appliedIndex + 1));
        raft.compact(snapshot);
    }

    private HardState persistable(HardState hs) {
        return hs == null || rules.persistsVotes() ? hs : new HardState(hs.term(), HardState.NOBODY);
    }

    private Reply notLeader() {
        return new Reply(Status.NOT_LEADER, null, raft.leaderId());
    }

    private Reply unknown() {
        return new Reply(Status.UNKNOWN, null, raft.leaderId());
    }

    public RaftNode raft() { return raft; }

    public KvStore store() { return store; }

    public long appliedIndex() { return appliedIndex; }

    @Override
    public void close() throws IOException {
        wal.close();
    }
}
