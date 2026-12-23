package dev.quorumkv.server;

import dev.quorumkv.raft.RaftConfig;
import dev.quorumkv.server.NodeConfig.Member;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/** A whole cluster in one process, over real sockets and files. Used by the demo, benchmark and tests. */
public final class LocalCluster implements AutoCloseable {
    private final Path directory;
    private final RaftConfig raft;
    private final Map<Integer, Member> members;
    private final Map<Integer, KvServer> running = new ConcurrentHashMap<>();

    public LocalCluster(int size, Path directory, RaftConfig raft) throws IOException {
        this.directory = directory;
        this.raft = raft;
        this.members = freeMembers(size);
        for (int id : members.keySet()) start(id);
    }

    public static Map<Integer, Member> freeMembers(int size) throws IOException {
        List<ServerSocket> held = new ArrayList<>();
        Map<Integer, Member> members = new TreeMap<>();
        try {
            for (int i = 0; i < 2 * size; i++) held.add(new ServerSocket(0));
            for (int i = 0; i < size; i++) {
                members.put(i + 1, new Member("127.0.0.1", held.get(2 * i).getLocalPort(), held.get(2 * i + 1).getLocalPort()));
            }
        } finally {
            for (ServerSocket socket : held) socket.close();
        }
        return members;
    }

    public void start(int id) throws IOException {
        if (running.containsKey(id)) return;
        running.put(id, new KvServer(new NodeConfig(id, members, directory.resolve("node-" + id), raft, false)));
    }

    public void kill(int id) {
        KvServer server = running.remove(id);
        if (server != null) server.close();
    }

    /** Cuts every link between nodes in {@code side} and the rest. */
    public void partition(Set<Integer> side) {
        running.forEach((id, server) -> {
            Set<Integer> cut = new HashSet<>();
            for (int other : members.keySet()) {
                if (side.contains(id) != side.contains(other)) cut.add(other);
            }
            server.blockPeers(cut);
        });
    }

    public Set<Integer> ids() {
        return members.keySet();
    }

    public KvServer node(int id) {
        return running.get(id);
    }

    public List<String> urls() {
        return members.values().stream().map(m -> "http://" + m.host() + ":" + m.httpPort()).toList();
    }

    /** The leader with the highest term, or -1. During a partition an older one may linger briefly. */
    public int leader() {
        int leader = -1;
        long term = -1;
        for (KvServer server : running.values()) {
            try {
                KvServer.Status status = server.status(0).get(1, TimeUnit.SECONDS);
                if (status.role().equals("LEADER") && status.term() > term) {
                    leader = status.id();
                    term = status.term();
                }
            } catch (Exception stopping) {
                // Not a candidate for leader.
            }
        }
        return leader;
    }

    public int awaitLeader() throws InterruptedException {
        for (int i = 0; i < 3000; i++) {
            int leader = leader();
            if (leader >= 0) return leader;
            Thread.sleep(5);
        }
        throw new IllegalStateException("no leader within 15 s");
    }

    @Override
    public void close() {
        for (int id : List.copyOf(running.keySet())) kill(id);
    }
}
