package dev.quorumkv.server;

import dev.quorumkv.kv.Command;
import dev.quorumkv.kv.Reply;
import dev.quorumkv.net.TcpTransport;
import dev.quorumkv.raft.LogEntry;
import dev.quorumkv.raft.RaftNode;
import dev.quorumkv.raft.SafetyRules;
import dev.quorumkv.raft.Snapshot;
import dev.quorumkv.storage.RealDisk;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Runs a {@link Replica} on real time, sockets and files. One thread owns the replica; everything else
 * hands it work through a queue. Work that arrives during an fsync forms the next batch, so throughput
 * grows with load while each batch still costs a single fsync (group commit).
 */
public final class KvServer implements AutoCloseable {
    private static final long TICK_NANOS = TimeUnit.MILLISECONDS.toNanos(10);
    private static final int MAX_BATCH = 4096;

    /** A consistent view of one node for operators and the dashboard. */
    public record Status(int id, String role, long term, int leader, long commitIndex, long appliedIndex,
                         long lastIndex, long snapshotIndex, int keys, Set<Integer> blockedPeers, List<LogEntry> tail) {}

    private final NodeConfig config;
    private final BlockingQueue<Runnable> inbox = new ArrayBlockingQueue<>(1 << 16);
    private final RealDisk disk;
    private final Replica replica;
    private final TcpTransport transport;
    private final HttpApi http;
    private final Thread loop;
    private volatile boolean running = true;

    public KvServer(NodeConfig config) throws IOException {
        this.config = config;
        this.disk = new RealDisk(config.dataDirectory());
        TcpTransport openedTransport = null;
        Replica openedReplica = null;
        try {
            Map<Integer, TcpTransport.Address> peers = new HashMap<>();
            config.members().forEach((id, m) -> {
                if (id != config.id()) peers.put(id, new TcpTransport.Address(m.host(), m.raftPort()));
            });
            openedTransport = new TcpTransport(config.id(), config.self().raftPort(), peers,
                    (from, message) -> enqueue(() -> replica().receive(from, message)));
            TcpTransport out = openedTransport;
            openedReplica = new Replica(config.id(), List.copyOf(config.members().keySet()), config.raft(),
                    SafetyRules.CORRECT, disk, new Random(new SecureRandom().nextLong()), out::send, IGNORE);
            this.transport = openedTransport;
            this.replica = openedReplica;
            this.http = new HttpApi(this, config);
        } catch (IOException | RuntimeException e) {
            if (openedTransport != null) openedTransport.close();
            if (openedReplica != null) openedReplica.close();
            disk.close();
            throw e;
        }
        this.loop = Thread.ofPlatform().name("raft-" + config.id()).start(this::runLoop);
    }

    private static final Replica.ApplyListener IGNORE = new Replica.ApplyListener() {
        @Override
        public void applied(LogEntry entry) {}

        @Override
        public void installed(Snapshot snapshot) {}
    };

    private Replica replica() {
        return replica;
    }

    // ---- Called from any thread ----

    public CompletableFuture<Reply> write(Command command) {
        var result = new CompletableFuture<Reply>();
        if (!enqueue(() -> replica.write(command, result::complete))) result.complete(stopped());
        return result;
    }

    public CompletableFuture<Reply> read(String key) {
        var result = new CompletableFuture<Reply>();
        if (!enqueue(() -> replica.read(key, result::complete))) result.complete(stopped());
        return result;
    }

    public CompletableFuture<Reply> readLocal(String key) {
        var result = new CompletableFuture<Reply>();
        if (!enqueue(() -> result.complete(replica.readLocal(key)))) result.complete(stopped());
        return result;
    }

    public CompletableFuture<Status> status(int tailEntries) {
        var result = new CompletableFuture<Status>();
        boolean accepted = enqueue(() -> {
            RaftNode raft = replica.raft();
            result.complete(new Status(raft.id(), raft.role().name(), raft.term(), raft.leaderId(), raft.commitIndex(),
                    replica.appliedIndex(), raft.lastIndex(), raft.snapshotIndex(), replica.store().size(),
                    transport.blocked(), raft.entriesFrom(raft.lastIndex() - tailEntries + 1)));
        });
        if (!accepted) result.completeExceptionally(new IOException("node stopped"));
        return result;
    }

    public void blockPeers(Set<Integer> peers) {
        transport.block(peers);
    }

    public boolean isRunning() {
        return running;
    }

    /** A full inbox makes callers wait, which slows clients and peers down instead of exhausting memory. */
    private boolean enqueue(Runnable work) {
        try {
            while (running) {
                if (inbox.offer(work, 100, TimeUnit.MILLISECONDS)) return true;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return false;
    }

    private static Reply stopped() {
        return Reply.of(Reply.Status.UNKNOWN, null);
    }

    // ---- The loop ----

    private void runLoop() {
        long nextTick = System.nanoTime() + TICK_NANOS;
        try {
            while (running) {
                Runnable work = inbox.poll(Math.max(0, nextTick - System.nanoTime()), TimeUnit.NANOSECONDS);
                for (int i = 0; work != null && i < MAX_BATCH; i++) {
                    work.run();
                    work = inbox.poll();
                }
                if (work != null) work.run();
                long now = System.nanoTime();
                if (now >= nextTick) {
                    replica.tick();
                    // After a long stall, do not replay the missed ticks: that would trigger an election.
                    nextTick = Math.max(nextTick + TICK_NANOS, now);
                }
                replica.flush();
            }
        } catch (InterruptedException e) {
            // close() was called.
        } catch (IOException | RuntimeException e) {
            // After a failed write or fsync the disk contents are unknown. Stopping is the only safe answer;
            // the other replicas carry on and this one recovers from its log when restarted.
            System.err.println("node " + config.id() + " stops: " + e);
        } finally {
            running = false;
            Thread.ofVirtual().start(this::release);
        }
    }

    private void release() {
        try {
            http.close();
            transport.close();
            replica.close();
            disk.close();
        } catch (IOException e) {
            System.err.println("node " + config.id() + ": " + e);
        } finally {
            released.complete(null);
        }
    }

    private final CompletableFuture<Void> released = new CompletableFuture<>();

    /** Stops abruptly, without flushing queued work or telling peers. Recovery never relies on a clean exit. */
    @Override
    public void close() {
        running = false;
        loop.interrupt();
        released.join();
    }

    public void awaitStop() {
        released.join();
    }
}
