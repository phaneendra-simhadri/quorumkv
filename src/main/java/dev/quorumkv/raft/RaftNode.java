package dev.quorumkv.raft;

import dev.quorumkv.raft.Message.AppendRequest;
import dev.quorumkv.raft.Message.AppendResponse;
import dev.quorumkv.raft.Message.SnapshotRequest;
import dev.quorumkv.raft.Message.SnapshotResponse;
import dev.quorumkv.raft.Message.VoteRequest;
import dev.quorumkv.raft.Message.VoteResponse;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

/**
 * Raft as a pure state machine: ticks and messages go in, a {@link Ready} comes out. It has no threads,
 * clock, network or disk, so the same input always gives the same output and a simulator can replay any
 * failure from a seed. Not thread-safe.
 *
 * <p>Covers elections with pre-vote and check-quorum, pipelined replication, snapshots, and
 * linearizable reads that skip the log (the ReadIndex protocol).
 */
public final class RaftNode {
    public enum Role { FOLLOWER, PRE_CANDIDATE, CANDIDATE, LEADER }

    /** What the leader knows about one follower. */
    private static final class Progress {
        long match;
        long next;
        /** Probing sends one message at a time until the logs are known to line up. */
        boolean probing = true;
        boolean probeSent;
        /** Index of the snapshot being transferred, or 0. */
        long snapshotIndex;
        int snapshotTicks;
        long ackedRound;
        boolean active = true;
    }

    private record PendingRead(long id, long round, long index) {}

    private final int id;
    private final int quorum;
    private final RaftConfig config;
    private final SafetyRules rules;
    private final Random random;
    private final Map<Integer, Progress> peers = new TreeMap<>();

    private long term;
    private int votedFor;
    private Role role = Role.FOLLOWER;
    private int leaderId = HardState.NOBODY;
    private final Set<Integer> votes = new HashSet<>();

    private final RaftLog log;
    private Snapshot snapshot;
    private long commitIndex;
    private long appliedIndex;

    private int electionElapsed;
    private int electionTimeout;
    private int heartbeatElapsed;

    private long readRound;
    private List<Long> newReads = new ArrayList<>();
    private List<PendingRead> pendingReads = new ArrayList<>();

    // Output collected since the last call to ready().
    private HardState savedHardState;
    private Snapshot installedSnapshot;
    private long firstUnsaved;
    private boolean heartbeatDue;
    private boolean appendDue;
    private List<Ready.Envelope> outbox = new ArrayList<>();
    private List<Ready.ReadReady> readyReads = new ArrayList<>();
    private List<Long> failedReads = new ArrayList<>();

    public RaftNode(int id, List<Integer> members, RaftConfig config, SafetyRules rules, Random random,
                    HardState hardState, Snapshot snapshot, List<LogEntry> entries) {
        if (!members.contains(id)) throw new IllegalArgumentException("node " + id + " is not in " + members);
        this.id = id;
        this.quorum = members.size() / 2 + 1;
        this.config = config;
        this.rules = rules;
        this.random = random;
        for (int member : members) {
            if (member != id) peers.put(member, new Progress());
        }
        this.term = hardState.term();
        this.votedFor = hardState.votedFor();
        this.savedHardState = hardState;
        this.snapshot = snapshot;
        this.log = new RaftLog(snapshot.index(), snapshot.term(), entries);
        this.commitIndex = snapshot.index();
        this.appliedIndex = snapshot.index();
        this.firstUnsaved = log.lastIndex() + 1;
        resetElectionTimer();
    }

    // ---- Inputs ----

    public void tick() {
        electionElapsed++;
        if (role != Role.LEADER) {
            if (electionElapsed >= electionTimeout) campaign(true);
            return;
        }
        if (++heartbeatElapsed >= config.heartbeatTicks()) {
            heartbeatElapsed = 0;
            heartbeatDue = true;
        }
        for (Progress p : peers.values()) {
            // The transfer may have been lost; give up waiting and let the next append resend it.
            if (p.snapshotIndex > 0 && ++p.snapshotTicks > 4 * config.electionTicks()) p.snapshotIndex = 0;
        }
        if (electionElapsed >= config.electionTicks()) {
            // Check-quorum: a leader cut off from the majority steps down so clients look elsewhere.
            electionElapsed = 0;
            int active = 1;
            for (Progress p : peers.values()) {
                if (p.active) active++;
                p.active = false;
            }
            if (active < quorum) becomeFollower(term, HardState.NOBODY);
        }
    }

    /** Appends a command if this node leads. Returns its log index, or -1. */
    public long propose(byte[] data) {
        if (role != Role.LEADER) return -1;
        return appendAsLeader(data);
    }

    /** Starts a linearizable read. The id comes back in {@link Ready#reads} or {@link Ready#failedReads}. */
    public boolean requestRead(long readId) {
        if (role != Role.LEADER) return false;
        newReads.add(readId);
        return true;
    }

    public void step(int from, Message message) {
        if (!peers.containsKey(from)) return;
        if (message.term() > term) {
            boolean speculative = message instanceof VoteRequest v && v.preVote()
                    || message instanceof VoteResponse r && r.preVote() && r.granted();
            if (!speculative) {
                boolean fromLeader = message instanceof AppendRequest || message instanceof SnapshotRequest;
                becomeFollower(message.term(), fromLeader ? from : HardState.NOBODY);
            }
        } else if (message.term() < term) {
            // Tell a stale candidate or leader about the newer term so it can catch up.
            switch (message) {
                case VoteRequest v -> send(from, new VoteResponse(term, false, v.preVote()));
                case AppendRequest a -> send(from, new AppendResponse(term, false, a.prevIndex(), 0, 0, 0, 0));
                case SnapshotRequest s -> send(from, new AppendResponse(term, false, 0, 0, 0, 0, 0));
                default -> { }
            }
            return;
        }
        switch (message) {
            case VoteRequest v -> onVoteRequest(from, v);
            case VoteResponse v -> onVoteResponse(from, v);
            case AppendRequest a -> onAppendRequest(from, a);
            case AppendResponse a -> onAppendResponse(from, a);
            case SnapshotRequest s -> onSnapshotRequest(from, s);
            case SnapshotResponse s -> onSnapshotResponse(from, s);
        }
    }

    /** Records a snapshot the driver took at the applied index and drops the entries it covers. */
    public void compact(Snapshot taken) {
        if (taken.index() > appliedIndex) throw new IllegalArgumentException("snapshot is ahead of applied index");
        snapshot = taken;
        log.compactTo(Math.max(log.baseIndex(), taken.index() - config.retainedEntries()));
    }

    // ---- Output ----

    public Ready ready() {
        if (role == Role.LEADER) {
            stampNewReads();
            if (heartbeatDue || appendDue) {
                for (var peer : peers.entrySet()) replicateTo(peer.getKey(), peer.getValue(), heartbeatDue);
            }
        }
        heartbeatDue = false;
        appendDue = false;

        HardState current = new HardState(term, votedFor);
        HardState changed = current.equals(savedHardState) ? null : current;
        savedHardState = current;

        List<LogEntry> unsaved = log.slice(firstUnsaved, Integer.MAX_VALUE, Long.MAX_VALUE);
        firstUnsaved = log.lastIndex() + 1;

        List<LogEntry> committed = commitIndex > appliedIndex
                ? log.slice(appliedIndex + 1, (int) (commitIndex - appliedIndex), Long.MAX_VALUE) : List.of();
        appliedIndex = commitIndex;

        Ready ready = new Ready(changed, installedSnapshot, unsaved, outbox, committed, readyReads, failedReads);
        installedSnapshot = null;
        outbox = new ArrayList<>();
        readyReads = new ArrayList<>();
        failedReads = new ArrayList<>();
        return ready;
    }

    // ---- Elections ----

    private void campaign(boolean preVote) {
        role = preVote ? Role.PRE_CANDIDATE : Role.CANDIDATE;
        leaderId = HardState.NOBODY;
        votes.clear();
        votes.add(id);
        resetElectionTimer();
        if (!preVote) {
            term++;
            votedFor = id;
        }
        if (votes.size() >= quorum) {
            wonElection();
            return;
        }
        long campaignTerm = preVote ? term + 1 : term;
        for (int peer : peers.keySet()) {
            send(peer, new VoteRequest(campaignTerm, log.lastIndex(), log.lastTerm(), preVote));
        }
    }

    private void wonElection() {
        if (role == Role.PRE_CANDIDATE) campaign(false);
        else becomeLeader();
    }

    private void onVoteRequest(int from, VoteRequest m) {
        boolean upToDate = rules.candidateIsUpToDate(m.lastTerm(), m.lastIndex(), log.lastTerm(), log.lastIndex());
        if (m.preVote()) {
            // While a leader is alive, refuse, so a node returning from a partition cannot depose it.
            boolean leaderAlive = leaderId != HardState.NOBODY && electionElapsed < config.electionTicks();
            boolean grant = m.term() > term && upToDate && !leaderAlive;
            send(from, new VoteResponse(grant ? m.term() : term, grant, true));
            return;
        }
        boolean grant = upToDate && (votedFor == HardState.NOBODY || votedFor == from);
        if (grant) {
            votedFor = from;
            resetElectionTimer();
        }
        send(from, new VoteResponse(term, grant, false));
    }

    private void onVoteResponse(int from, VoteResponse m) {
        Role expected = m.preVote() ? Role.PRE_CANDIDATE : Role.CANDIDATE;
        long expectedTerm = m.preVote() ? term + 1 : term;
        if (role != expected || !m.granted() || m.term() != expectedTerm) return;
        votes.add(from);
        if (votes.size() >= quorum) wonElection();
    }

    private void becomeFollower(long newTerm, int leader) {
        if (newTerm > term) {
            term = newTerm;
            votedFor = HardState.NOBODY;
        }
        if (role == Role.LEADER) {
            failedReads.addAll(newReads);
            for (PendingRead read : pendingReads) failedReads.add(read.id());
            newReads = new ArrayList<>();
            pendingReads = new ArrayList<>();
        }
        role = Role.FOLLOWER;
        leaderId = leader;
        resetElectionTimer();
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        electionElapsed = 0;
        heartbeatElapsed = 0;
        heartbeatDue = true;
        for (var peer : peers.entrySet()) {
            Progress p = new Progress();
            p.next = log.lastIndex() + 1;
            peer.setValue(p);
        }
        // Earlier entries cannot commit until something from this term does, so write a no-op now.
        appendAsLeader(LogEntry.NOOP);
    }

    private void resetElectionTimer() {
        electionElapsed = 0;
        electionTimeout = config.electionTicks() + random.nextInt(config.electionTicks());
    }

    // ---- Replication, leader side ----

    private long appendAsLeader(byte[] data) {
        long index = log.lastIndex() + 1;
        log.append(new LogEntry(index, term, data));
        appendDue = true;
        maybeCommit();
        return index;
    }

    private void replicateTo(int peer, Progress p, boolean heartbeat) {
        if (p.snapshotIndex > 0) {
            // Keep the follower from calling an election while it digests the snapshot.
            if (heartbeat) send(peer, new AppendRequest(term, 0, 0, List.of(), 0, readRound));
            return;
        }
        if (p.probing && p.probeSent && !heartbeat) return;
        boolean mustSend = heartbeat;
        while (true) {
            long prev = p.next - 1;
            long prevTerm = log.term(prev);
            if (prevTerm < 0) {
                p.snapshotIndex = snapshot.index();
                p.snapshotTicks = 0;
                send(peer, new SnapshotRequest(term, snapshot));
                return;
            }
            boolean windowFull = p.next - p.match > config.maxInflight();
            List<LogEntry> entries = windowFull ? List.of()
                    : log.slice(p.next, config.maxEntriesPerMessage(), config.maxBytesPerMessage());
            if (entries.isEmpty() && !mustSend) return;
            send(peer, new AppendRequest(term, prev, prevTerm, entries, commitIndex, readRound));
            mustSend = false;
            if (p.probing) {
                p.probeSent = true;
                return;
            }
            // Pipelining: assume it arrives. If it does not, a later message is rejected and we back up.
            p.next += entries.size();
        }
    }

    private void onAppendResponse(int from, AppendResponse m) {
        if (role != Role.LEADER) return;
        Progress p = peers.get(from);
        p.active = true;
        p.ackedRound = Math.max(p.ackedRound, m.readRound());
        if (m.success()) {
            advance(p, m.matchIndex());
        } else if (p.snapshotIndex == 0 && m.prevIndex() > p.match && (!p.probing || m.prevIndex() == p.next - 1)) {
            p.next = Math.max(p.match + 1, nextAfterConflict(m));
            p.probing = true;
            p.probeSent = false;
            replicateTo(from, p, true);
        }
        releaseConfirmedReads();
    }

    private void onSnapshotResponse(int from, SnapshotResponse m) {
        if (role != Role.LEADER) return;
        Progress p = peers.get(from);
        p.active = true;
        advance(p, m.matchIndex());
    }

    private void advance(Progress p, long matchIndex) {
        if (matchIndex > p.match) {
            p.match = matchIndex;
            maybeCommit();
        }
        p.next = Math.max(p.next, p.match + 1);
        if (p.snapshotIndex > 0 && p.match >= p.snapshotIndex) p.snapshotIndex = 0;
        if (matchIndex >= p.next - 1) {
            p.probing = false;
            p.probeSent = false;
        }
        if (p.next <= log.lastIndex()) appendDue = true;
    }

    private long nextAfterConflict(AppendResponse m) {
        if (m.hintTerm() == 0) return Math.min(m.hintIndex(), m.prevIndex());
        long index = m.prevIndex() - 1;
        while (index > log.baseIndex() && log.term(index) > m.hintTerm()) index--;
        // If we share the conflicting term, resume right after our last entry in it.
        return log.term(index) == m.hintTerm() ? index + 1 : Math.min(index + 1, m.hintIndex());
    }

    private void maybeCommit() {
        long[] match = new long[peers.size() + 1];
        int i = 0;
        match[i++] = log.lastIndex();
        for (Progress p : peers.values()) match[i++] = p.match;
        Arrays.sort(match);
        long majority = match[match.length - quorum];
        if (majority > commitIndex && rules.leaderMayCommit(log.term(majority), term)) commitIndex = majority;
    }

    // ---- Replication, follower side ----

    private void onAppendRequest(int from, AppendRequest m) {
        acceptLeader(from);
        // Entries we already compacted were committed, so they are known to match.
        if (m.prevIndex() >= log.baseIndex() && log.term(m.prevIndex()) != m.prevTerm()) {
            long hintIndex = log.lastIndex() + 1;
            long hintTerm = 0;
            if (m.prevIndex() <= log.lastIndex()) {
                hintTerm = log.term(m.prevIndex());
                hintIndex = m.prevIndex();
                while (hintIndex - 1 > log.baseIndex() && log.term(hintIndex - 1) == hintTerm) hintIndex--;
            }
            send(from, new AppendResponse(term, false, m.prevIndex(), 0, hintIndex, hintTerm, m.readRound()));
            return;
        }
        for (LogEntry entry : m.entries()) {
            if (entry.index() <= log.baseIndex()) continue;
            if (entry.index() <= log.lastIndex()) {
                if (log.term(entry.index()) == entry.term()) continue;
                if (entry.index() <= commitIndex) throw new IllegalStateException("conflict below commit index");
                log.truncateFrom(entry.index());
                firstUnsaved = Math.min(firstUnsaved, entry.index());
            }
            log.append(entry);
        }
        long lastVerified = m.prevIndex() + m.entries().size();
        commitIndex = Math.max(commitIndex, rules.followerCommit(m.commit(), lastVerified, log.lastIndex()));
        send(from, new AppendResponse(term, true, m.prevIndex(), lastVerified, 0, 0, m.readRound()));
    }

    private void onSnapshotRequest(int from, SnapshotRequest m) {
        acceptLeader(from);
        Snapshot s = m.snapshot();
        if (s.index() > commitIndex) {
            if (log.term(s.index()) == s.term()) {
                commitIndex = s.index(); // We already hold these entries; just apply them.
            } else {
                log.resetTo(s.index(), s.term());
                snapshot = s;
                installedSnapshot = s;
                commitIndex = s.index();
                appliedIndex = s.index();
                firstUnsaved = s.index() + 1;
            }
        }
        send(from, new SnapshotResponse(term, commitIndex));
    }

    private void acceptLeader(int from) {
        if (role != Role.FOLLOWER) becomeFollower(term, from);
        leaderId = from;
        electionElapsed = 0;
    }

    // ---- Linearizable reads ----

    /** All reads that arrived since the last ready() share one heartbeat round. */
    private void stampNewReads() {
        if (newReads.isEmpty()) return;
        if (rules.readsWaitForCommitInTerm() && log.term(commitIndex) != term) return;
        readRound++;
        for (long readId : newReads) pendingReads.add(new PendingRead(readId, readRound, commitIndex));
        newReads = new ArrayList<>();
        heartbeatDue = true;
        releaseConfirmedReads();
    }

    private void releaseConfirmedReads() {
        if (pendingReads.isEmpty()) return;
        long[] acked = new long[peers.size() + 1];
        int i = 0;
        acked[i++] = readRound;
        for (Progress p : peers.values()) acked[i++] = p.ackedRound;
        Arrays.sort(acked);
        long confirmed = rules.readsConfirmLeadership() ? acked[acked.length - quorum] : readRound;
        List<PendingRead> waiting = new ArrayList<>();
        for (PendingRead read : pendingReads) {
            if (read.round() <= confirmed) readyReads.add(new Ready.ReadReady(read.id(), read.index()));
            else waiting.add(read);
        }
        pendingReads = waiting;
    }

    private void send(int to, Message message) {
        outbox.add(new Ready.Envelope(to, message));
    }

    // ---- State ----

    public int id() { return id; }

    public Role role() { return role; }

    public long term() { return term; }

    public int leaderId() { return leaderId; }

    public long commitIndex() { return commitIndex; }

    public long lastIndex() { return log.lastIndex(); }

    public long snapshotIndex() { return snapshot.index(); }

    public long termAt(long index) { return log.term(index); }

    public HardState hardState() { return new HardState(term, votedFor); }

    /** Entries from {@code from} onwards that are still in memory. */
    public List<LogEntry> entriesFrom(long from) {
        return log.slice(Math.max(from, log.baseIndex() + 1), Integer.MAX_VALUE, Long.MAX_VALUE);
    }
}
