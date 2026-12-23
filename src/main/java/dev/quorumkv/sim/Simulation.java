package dev.quorumkv.sim;

import dev.quorumkv.kv.Command;
import dev.quorumkv.kv.Command.Op;
import dev.quorumkv.kv.Reply;
import dev.quorumkv.kv.Reply.Status;
import dev.quorumkv.raft.HardState;
import dev.quorumkv.raft.LogEntry;
import dev.quorumkv.raft.Message;
import dev.quorumkv.raft.MessageCodec;
import dev.quorumkv.raft.RaftConfig;
import dev.quorumkv.raft.RaftNode;
import dev.quorumkv.raft.SafetyRules;
import dev.quorumkv.raft.Snapshot;
import dev.quorumkv.server.Replica;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.function.Consumer;
import java.util.stream.IntStream;

/**
 * Runs a whole cluster, its clients and a stream of failures inside one thread on a virtual clock.
 *
 * <p>Every source of chance is one seeded {@link Random}, so a seed is a complete reproduction of a run.
 * The nodes are real {@link Replica}s writing a real write-ahead log to a fake disk; only the
 * network, clock and disk are simulated.
 *
 * <p>Checked throughout: one leader per term, and every replica applies the same entry at each index.
 * Checked at the end: the cluster recovers once faults stop, all replicas hold identical data, and the
 * clients' view of history is linearizable.
 */
public final class Simulation {
    private static final long MILLIS = 1000;
    private static final long TICK = 10 * MILLIS;
    private static final long FAULT_LIMIT = 20_000 * MILLIS;
    private static final long RECOVERY_LIMIT = 60_000 * MILLIS;

    public record Options(int clients, int opsPerClient, SafetyRules rules, Consumer<String> trace) {
        public static Options standard(SafetyRules rules) {
            return new Options(6, 60, rules, null);
        }
    }

    /**
     * Swarm testing: each seed gets its own cluster shape and style of failure. One fixed mix of faults
     * never reaches some bugs, because the common faults keep getting in the way of the rare ones.
     *
     * @param maxRebootMillis short reboots let a node act again in a term it already voted in
     * @param curse           chance that winning an election or casting a vote dooms a node to crash within a
     *                        few steps, possibly before it has told anyone
     * @param maxDelayMicros  slow networks make rival candidates in the same term common
     */
    private record Climate(int nodes, RaftConfig raft, int maxRebootMillis, double curse, int maxCalmMillis,
                           int maxDelayMicros) {
        static Climate from(Random random) {
            int electionTicks = 6 + random.nextInt(15);
            // Small limits exercise snapshots, batching and flow control within seconds of virtual time.
            RaftConfig raft = new RaftConfig(electionTicks, Math.max(1, electionTicks / 5),
                    random.nextBoolean() ? 1 : 1 + random.nextInt(8),
                    4096, 8 + random.nextInt(32), 20 + random.nextInt(60), random.nextInt(16));
            return new Climate(random.nextBoolean() ? 3 : 5, raft, random.nextBoolean() ? 40 : 1500,
                    random.nextInt(3) == 0 ? 0.5 : 0, random.nextBoolean() ? 150 : 800,
                    random.nextInt(3) == 0 ? 50_000 : 5_000);
        }
    }

    /** @param violation null when the run was correct */
    public record Result(long seed, String violation, long virtualMicros, int operations, int crashes,
                         int partitions, int elections, int snapshotsInstalled, long messages, long fingerprint) {}

    private static final class Violation extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Violation(String message) {
            super(message, null, false, false);
        }
    }

    private record Event(long time, long order, Runnable action) implements Comparable<Event> {
        @Override
        public int compareTo(Event other) {
            int byTime = Long.compare(time, other.time);
            return byTime != 0 ? byTime : Long.compare(order, other.order);
        }
    }

    private final class Node {
        final int id;
        final SimDisk disk = new SimDisk(random);
        /** Clocks drift: this node's timers run up to 20% fast or slow. */
        final double clockRate = 0.8 + 0.4 * random.nextDouble();
        Replica replica;
        /** Changes on every crash so events meant for an earlier life are ignored. */
        int life;
        long pausedUntil;
        boolean flushScheduled;
        HardState lastVote;

        Node(int id) {
            this.id = id;
        }

        void start() {
            try {
                replica = new Replica(id, members, climate.raft(), options.rules(), disk, random,
                        (to, message) -> transmit(id, to, message), new Replica.ApplyListener() {
                            @Override
                            public void applied(LogEntry entry) {
                                checkApplied(id, entry);
                            }

                            @Override
                            public void installed(Snapshot snapshot) {
                                snapshotsInstalled++;
                                trace("node %d installs the snapshot at %d", id, snapshot.index());
                            }
                        });
                trace("node %d starts: term %d, log to %d, snapshot at %d", id, replica.raft().term(),
                        replica.raft().lastIndex(), replica.raft().snapshotIndex());
                scheduleTick();
            } catch (SimDisk.Crash e) {
                crash();
            } catch (IOException e) {
                throw new Violation("node " + id + " cannot recover its log: " + e.getMessage());
            }
        }

        void crash() {
            trace("node %d crashes", id);
            crashes++;
            replica = null;
            life++;
            pausedUntil = 0;
            flushScheduled = false;
            disk.loseUnsynced();
            after(random.nextInt(climate.maxRebootMillis()) * MILLIS, () -> {
                if (replica == null) start();
            });
        }

        void scheduleTick() {
            onNode((long) (TICK * clockRate), () -> {
                replica.tick();
                scheduleFlush();
                scheduleTick();
            });
        }

        /** Runs {@code action} on this node unless it crashes first; a paused node catches up later. */
        void onNode(long delay, Runnable action) {
            int scheduledLife = life;
            after(delay, () -> {
                if (life != scheduledLife || replica == null) return;
                if (now < pausedUntil) onNode(pausedUntil - now, action);
                else action.run();
            });
        }

        /** Work arriving within the same moment shares one flush, like the real event loop. */
        void scheduleFlush() {
            if (flushScheduled) return;
            flushScheduled = true;
            onNode(random.nextInt(2000), () -> {
                flushScheduled = false;
                RaftNode raft = replica.raft();
                boolean justElected = raft.role() == RaftNode.Role.LEADER && !leaders.containsKey(raft.term());
                boolean justVoted = !raft.hardState().equals(lastVote) && raft.hardState().votedFor() >= 0;
                lastVote = raft.hardState();
                if (faultsActive && (justElected || justVoted) && random.nextDouble() < climate.curse()) {
                    disk.crashAfter(random.nextInt(justElected ? 12 : 5));
                }
                try {
                    replica.flush();
                } catch (SimDisk.Crash e) {
                    crash();
                    return;
                } catch (IOException e) {
                    throw new Violation("disk error: " + e.getMessage());
                }
                checkLeader(replica.raft());
            });
        }
    }

    /** Placeholder for a client between operations. */
    private static final Operation THINKING = new Operation(-1, "", null, 0, 0, null);

    private final class Client {
        final int index;
        long clientId;
        long seq;
        int opsLeft = options.opsPerClient();
        int attempt;
        int target;
        /** Set at the end, when the client reads every key once to expose lost writes. */
        List<String> finalReads = new ArrayList<>();
        Operation current;

        Client(int index) {
            this.index = index;
            this.clientId = index + 1;
            this.target = random.nextInt(climate.nodes());
        }

        void next() {
            if (opsLeft == 0 && finalReads.isEmpty()) {
                current = null;
                return;
            }
            String key;
            Command write = null;
            if (opsLeft > 0) {
                opsLeft--;
                boolean counter = random.nextInt(3) == 0;
                key = counter ? "counter" : "key" + random.nextInt(3);
                if (random.nextInt(5) >= 2) write = randomWrite(key, counter);
            } else {
                key = finalReads.removeLast();
            }
            current = new Operation(index, key, write, now, Operation.PENDING, null);
            attempt();
        }

        private Command randomWrite(String key, boolean counter) {
            seq++;
            if (counter) return new Command(clientId, seq, Op.INCREMENT, key, "1", null);
            // Every written value is unique, so a read identifies exactly which write it saw.
            String value = "c" + clientId + "s" + seq;
            return switch (random.nextInt(6)) {
                case 0 -> new Command(clientId, seq, Op.DELETE, key, null, null);
                case 1, 2 -> new Command(clientId, seq, Op.CAS, key, value, lastSeen.get(key));
                default -> new Command(clientId, seq, Op.PUT, key, value, null);
            };
        }

        void attempt() {
            Operation op = current;
            int thisAttempt = ++attempt;
            Node node = nodes.get(target);
            if (!lost()) {
                node.onNode(delay(), () -> {
                    Consumer<Reply> respond = reply -> {
                        if (!lost()) after(delay(), () -> onReply(op, thisAttempt, reply));
                    };
                    if (op.write() == null) node.replica.read(op.key(), respond);
                    else node.replica.write(op.write(), respond);
                    node.scheduleFlush();
                });
            }
            after((300 + random.nextInt(500)) * MILLIS, () -> {
                if (attempt == thisAttempt && current == op) retry(op, -1);
            });
        }

        void onReply(Operation op, int fromAttempt, Reply reply) {
            if (current != op) return;
            if (reply.status() == Status.NOT_LEADER || reply.status() == Status.UNKNOWN) {
                if (attempt == fromAttempt) {
                    attempt++;
                    after((5 + random.nextInt(50)) * MILLIS, () -> {
                        if (current == op) retry(op, reply.leader());
                    });
                }
                return;
            }
            history.add(new Operation(index, op.key(), op.write(), op.start(), now, reply));
            if (reply.value() != null || op.write() == null) lastSeen.put(op.key(), reply.value());
            attempt++;
            current = THINKING; // A late duplicate reply must not complete the operation twice.
            after(random.nextInt(60) * MILLIS, this::next);
        }

        private void retry(Operation op, int leader) {
            if (faultsActive && random.nextInt(60) == 0) {
                // Give up like a crashed client. The operation may still take effect at any later time.
                history.add(op);
                clientId += options.clients();
                seq = 0;
                attempt++;
                next();
                return;
            }
            target = leader >= 0 && random.nextInt(4) != 0 ? leader : random.nextInt(climate.nodes());
            attempt();
        }
    }

    private final long seed;
    private final Options options;
    private final Random random;
    private final Climate climate;
    private final List<Integer> members;
    private final List<Node> nodes = new ArrayList<>();
    private final List<Client> clients = new ArrayList<>();
    private final PriorityQueue<Event> events = new PriorityQueue<>();
    private final List<Operation> history = new ArrayList<>();
    private final Map<String, String> lastSeen = new HashMap<>();
    private final Map<Long, Integer> leaders = new HashMap<>();
    private final Map<Long, LogEntry> committed = new HashMap<>();
    /** linkCut[a][b] blocks messages from a to b only, so partitions can be one-way. */
    private final boolean[][] linkCut;
    private double lossRate;
    private boolean faultsActive = true;
    private long now;
    private long nextOrder;
    private int crashes;
    private int partitions;
    private int snapshotsInstalled;
    private long messages;
    private long fingerprint = 17;

    private Simulation(long seed, Options options) {
        this.seed = seed;
        this.options = options;
        this.random = new Random(seed * 0x9E3779B97F4A7C15L);
        this.climate = Climate.from(random);
        this.members = IntStream.range(0, climate.nodes()).boxed().toList();
        this.linkCut = new boolean[climate.nodes()][climate.nodes()];
    }

    public static Result run(long seed, Options options) {
        return new Simulation(seed, options).run();
    }

    private Result run() {
        String violation = null;
        try {
            for (int id : members) nodes.add(new Node(id));
            for (Node node : nodes) node.start();
            for (int i = 0; i < options.clients(); i++) clients.add(new Client(i));
            for (Client client : clients) after(random.nextInt(500) * MILLIS, client::next);
            after(500 * MILLIS, this::injectFault);

            runUntil(this::clientsDone, FAULT_LIMIT);
            stopFaults();
            runUntil(() -> clientsDone() && settled(), now + RECOVERY_LIMIT);
            for (Client client : clients) {
                client.finalReads.addAll(List.of("counter", "key0", "key1", "key2"));
                client.next();
            }
            runUntil(() -> clientsDone() && settled(), now + RECOVERY_LIMIT);
            checkReplicasAgree();
            List<Operation> bad = LinearizabilityChecker.findViolation(history);
            if (bad != null) throw new Violation("not linearizable: " + describe(bad));
        } catch (Violation e) {
            violation = e.getMessage();
        } catch (IllegalStateException e) {
            violation = "internal check failed: " + e.getMessage();
        }
        if (violation != null) trace("VIOLATION %s", violation);
        return new Result(seed, violation, now, history.size(), crashes, partitions, leaders.size(),
                snapshotsInstalled, messages, fingerprint);
    }

    // ---- Clock and network ----

    private void after(long delay, Runnable action) {
        events.add(new Event(now + delay, nextOrder++, action));
    }

    private interface Condition {
        boolean holds();
    }

    private void runUntil(Condition condition, long limit) {
        while (!condition.holds()) {
            if (events.peek().time() > limit) {
                now = limit;
                if (faultsActive) return; // Clients may stay blocked while faults continue; that is allowed.
                throw new Violation("no recovery within 60 s of the last fault: " + describeNodes());
            }
            Event event = events.poll();
            now = event.time();
            fingerprint = fingerprint * 31 + now;
            event.action().run();
        }
    }

    private long delay() {
        // Mostly fast, with a long tail that reorders messages.
        return random.nextInt(20) == 0 ? random.nextInt(200) * MILLIS : 200 + random.nextInt(climate.maxDelayMicros());
    }

    private boolean lost() {
        return random.nextDouble() < lossRate;
    }

    private void transmit(int from, int to, Message message) {
        nodes.get(from).disk.step();
        messages++;
        byte[] wire = MessageCodec.encode(message);
        int copies = lost() ? 0 : faultsActive && random.nextInt(50) == 0 ? 2 : 1;
        for (int i = 0; i < copies; i++) {
            Node target = nodes.get(to);
            target.onNode(delay(), () -> {
                if (linkCut[from][to]) return;
                Message received;
                try {
                    received = MessageCodec.decode(wire);
                } catch (IOException e) {
                    throw new Violation("cannot decode " + message);
                }
                target.replica.receive(from, received);
                target.scheduleFlush();
            });
        }
    }

    // ---- Faults ----

    private void injectFault() {
        if (!faultsActive) return;
        Node victim = nodes.get(random.nextInt(nodes.size()));
        Node leader = nodes.stream().filter(n -> n.replica != null && n.replica.raft().role() == RaftNode.Role.LEADER)
                .findFirst().orElse(victim);
        if (random.nextBoolean()) victim = leader; // Leaders are where the interesting failures are.
        switch (random.nextInt(9)) {
            case 0 -> {
                if (victim.replica != null) victim.crash();
            }
            case 1, 2 -> victim.disk.crashAfter(random.nextInt(12)); // Dies halfway through a write or broadcast.
            case 3 -> {
                victim.pausedUntil = now + random.nextInt(1500) * MILLIS;
                trace("node %d freezes", victim.id);
            }
            case 4 -> {
                for (int i = 0; i < nodes.size(); i++) cut(victim.id, i, true, true);
                partitions++;
                trace("node %d is isolated", victim.id);
            }
            case 5 -> {
                boolean[] side = new boolean[nodes.size()];
                for (int i = 0; i < side.length; i++) side[i] = random.nextBoolean();
                for (int a = 0; a < side.length; a++) {
                    for (int b = 0; b < side.length; b++) linkCut[a][b] = side[a] != side[b];
                }
                partitions++;
                trace("network splits %s", Arrays.toString(side));
            }
            case 6 -> {
                int other = random.nextInt(nodes.size());
                cut(victim.id, other, true, false);
                partitions++;
                trace("node %d can no longer reach node %d", victim.id, other);
            }
            case 7 -> {
                lossRate = random.nextDouble() * 0.3;
                trace("network loses %.0f%% of messages", lossRate * 100);
            }
            default -> heal();
        }
        if (random.nextInt(4) == 0) heal();
        after((20 + random.nextInt(climate.maxCalmMillis())) * MILLIS, this::injectFault);
    }

    private void cut(int a, int b, boolean outgoing, boolean incoming) {
        if (a == b) return;
        if (outgoing) linkCut[a][b] = true;
        if (incoming) linkCut[b][a] = true;
    }

    private void heal() {
        for (boolean[] row : linkCut) Arrays.fill(row, false);
        lossRate = 0;
        trace("network heals");
    }

    private void stopFaults() {
        faultsActive = false;
        heal();
        for (Node node : nodes) {
            node.disk.crashAfter(-1);
            node.pausedUntil = 0;
        }
    }

    // ---- Checks ----

    private void checkLeader(RaftNode raft) {
        if (raft.role() != RaftNode.Role.LEADER) return;
        Integer other = leaders.putIfAbsent(raft.term(), raft.id());
        if (other == null) {
            trace("node %d leads term %d", raft.id(), raft.term());
        } else if (other != raft.id()) {
            throw new Violation("two leaders in term " + raft.term() + ": nodes " + other + " and " + raft.id());
        }
    }

    private void checkApplied(int node, LogEntry entry) {
        LogEntry first = committed.putIfAbsent(entry.index(), entry);
        if (first != null && (first.term() != entry.term() || !Arrays.equals(first.data(), entry.data()))) {
            throw new Violation("replicas disagree at index " + entry.index() + ": node " + node + " applied term "
                    + entry.term() + ", an earlier replica applied term " + first.term());
        }
    }

    private boolean clientsDone() {
        return clients.stream().allMatch(c -> c.current == null && c.opsLeft == 0 && c.finalReads.isEmpty());
    }

    private boolean settled() {
        long applied = -1;
        for (Node node : nodes) {
            if (node.replica == null) return false;
            if (applied >= 0 && node.replica.appliedIndex() != applied) return false;
            applied = node.replica.appliedIndex();
        }
        return nodes.stream().anyMatch(n -> n.replica.raft().role() == RaftNode.Role.LEADER
                && n.replica.appliedIndex() == n.replica.raft().lastIndex());
    }

    private void checkReplicasAgree() {
        byte[] expected = nodes.getFirst().replica.store().serialize();
        for (Node node : nodes) {
            if (!Arrays.equals(expected, node.replica.store().serialize())) {
                throw new Violation("node " + node.id + " ended with different data");
            }
        }
    }

    private String describeNodes() {
        StringBuilder out = new StringBuilder();
        for (Node node : nodes) {
            out.append("\n    node ").append(node.id);
            if (node.replica == null) {
                out.append(" is down");
                continue;
            }
            RaftNode raft = node.replica.raft();
            out.append(" %s term %d, last %d, commit %d, applied %d, snapshot %d".formatted(raft.role(), raft.term(),
                    raft.lastIndex(), raft.commitIndex(), node.replica.appliedIndex(), raft.snapshotIndex()));
        }
        for (Client client : clients) out.append("\n    client ").append(client.index).append(' ').append(client.current);
        return out.toString();
    }

    private static String describe(List<Operation> ops) {
        StringBuilder out = new StringBuilder("key ").append(ops.getFirst().key());
        ops.stream().sorted((a, b) -> Long.compare(a.start(), b.start())).forEach(op -> out.append("\n    ").append(op));
        return out.toString();
    }

    private void trace(String format, Object... args) {
        if (options.trace() != null) options.trace().accept("%10.3f ms  ".formatted(now / 1000.0) + format.formatted(args));
    }
}
