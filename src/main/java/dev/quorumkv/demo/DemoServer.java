package dev.quorumkv.demo;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.quorumkv.client.KvClient;
import dev.quorumkv.kv.Reply;
import dev.quorumkv.raft.RaftConfig;
import dev.quorumkv.server.Json;
import dev.quorumkv.server.KvServer;
import dev.quorumkv.server.LocalCluster;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Five real nodes, constant traffic, and buttons that break things. Every client increments one shared
 * counter, so a lost or repeated write shows up at once as a counter that disagrees with the clients.
 */
public final class DemoServer {
    private static final int NODES = 5;
    private static final int CLIENTS = 8;
    private static final int BUCKET_MILLIS = 100;
    private static final int BUCKETS = 300;
    private static final String COUNTER = "demo-counter";

    private record Event(long id, long time, String text) {}

    private final LocalCluster cluster;
    private final KvClient console;
    private final AtomicLong started = new AtomicLong();
    private final AtomicLong acknowledged = new AtomicLong();
    private final Deque<Integer> throughput = new ArrayDeque<>();
    private final Deque<Event> events = new ArrayDeque<>();
    private volatile Set<Integer> minority = Set.of();
    private volatile boolean traffic = true;
    private volatile long counter;
    private volatile long lost;
    private volatile long repeated;
    private long nextEvent;
    private int lastLeader = -1;
    private long leaderLostAt;

    private DemoServer() throws IOException {
        RaftConfig raft = new RaftConfig(25, 5, 1024, 1 << 20, 8192, 2_000, 200);
        this.cluster = new LocalCluster(NODES, Files.createTempDirectory("quorumkv-demo"), raft);
        this.console = new KvClient(cluster.urls(), Duration.ofSeconds(3));
    }

    public static void run(int port) throws Exception {
        DemoServer demo = new DemoServer();
        // Loopback only: this page can kill nodes.
        HttpServer http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);
        http.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        http.createContext("/", demo::page);
        http.createContext("/api/state", exchange -> respond(exchange, 200, "application/json", Json.write(demo.state())));
        http.createContext("/api/action", demo::action);
        http.createContext("/api/kv", demo::keyValue);
        http.start();
        for (int i = 0; i < CLIENTS; i++) Thread.ofVirtual().start(demo::generateTraffic);
        Thread.ofVirtual().start(demo::audit);
        Thread.ofPlatform().daemon().start(demo::watch);
        System.out.println("QuorumKV demo: open http://localhost:" + port);
        Thread.currentThread().join();
    }

    // ---- Background work ----

    private void generateTraffic() {
        KvClient client = new KvClient(cluster.urls(), Duration.ofHours(1));
        try {
            while (true) {
                if (traffic) {
                    started.incrementAndGet();
                    client.increment(COUNTER, 1);
                    acknowledged.incrementAndGet();
                }
                Thread.sleep(traffic ? 4 : 50);
            }
        } catch (IOException | InterruptedException e) {
            log("A client gave up: " + e.getMessage());
        }
    }

    /** The stored value must lie between what was acknowledged before the read and what was started after it. */
    private void audit() {
        KvClient client = new KvClient(cluster.urls(), Duration.ofHours(1));
        try {
            while (true) {
                long atLeast = acknowledged.get();
                Reply reply = client.get(COUNTER);
                long atMost = started.get();
                counter = reply.value() == null ? 0 : Long.parseLong(reply.value());
                lost = Math.max(0, atLeast - counter);
                repeated = Math.max(0, counter - atMost);
                Thread.sleep(250);
            }
        } catch (IOException | InterruptedException e) {
            log("The audit stopped: " + e.getMessage());
        }
    }

    private void watch() {
        long previous = 0;
        long next = System.nanoTime();
        while (true) {
            next += TimeUnit.MILLISECONDS.toNanos(BUCKET_MILLIS);
            try {
                TimeUnit.NANOSECONDS.sleep(next - System.nanoTime());
            } catch (InterruptedException e) {
                return;
            }
            long now = acknowledged.get();
            synchronized (this) {
                throughput.addLast((int) (now - previous));
                if (throughput.size() > BUCKETS) throughput.removeFirst();
            }
            previous = now;
            int leader = cluster.leader();
            if (leader == lastLeader) continue;
            if (leader < 0) {
                leaderLostAt = System.nanoTime();
                log("No leader. Writes wait until a majority elects one.");
            } else {
                String gap = leaderLostAt == 0 ? "" : " after about "
                        + (System.nanoTime() - leaderLostAt) / 1_000_000 + " ms without a leader";
                log("Node " + leader + " won the election" + gap + ".");
                leaderLostAt = 0;
            }
            lastLeader = leader;
        }
    }

    private synchronized void log(String text) {
        events.addFirst(new Event(nextEvent++, System.currentTimeMillis(), text));
        if (events.size() > 40) events.removeLast();
    }

    // ---- HTTP ----

    private Map<String, Object> state() {
        List<Object> nodes = new ArrayList<>();
        for (int id : cluster.ids()) {
            Map<String, Object> node = new LinkedHashMap<>();
            node.put("id", id);
            KvServer server = cluster.node(id);
            try {
                if (server == null) throw new IOException("down");
                KvServer.Status s = server.status(0).get(500, TimeUnit.MILLISECONDS);
                node.put("role", s.role());
                node.put("term", s.term());
                node.put("last", s.lastIndex());
                node.put("commit", s.commitIndex());
                node.put("snapshot", s.snapshotIndex());
                node.put("blocked", s.blockedPeers());
            } catch (Exception e) {
                node.put("role", "DOWN");
                node.put("blocked", Set.of());
            }
            nodes.add(node);
        }
        Map<String, Object> state = new LinkedHashMap<>();
        state.put("nodes", nodes);
        state.put("traffic", traffic);
        state.put("acknowledged", acknowledged.get());
        state.put("counter", counter);
        state.put("lost", lost);
        state.put("repeated", repeated);
        state.put("bucketMillis", BUCKET_MILLIS);
        synchronized (this) {
            state.put("throughput", List.copyOf(throughput));
            state.put("events", events.stream().map(e -> Map.of("id", e.id(), "time", e.time(), "text", e.text())).toList());
        }
        return state;
    }

    private void action(HttpExchange exchange) throws IOException {
        if (!isFromOurPage(exchange)) return;
        String[] words = new String(exchange.getRequestBody().readNBytes(100), StandardCharsets.UTF_8).split(" ");
        synchronized (cluster) {
            switch (words[0]) {
                case "kill" -> {
                    int id = words[1].equals("leader") ? cluster.leader() : Integer.parseInt(words[1]);
                    if (id > 0 && cluster.node(id) != null) {
                        log("You killed node " + id + ".");
                        cluster.kill(id);
                    }
                }
                case "restart" -> {
                    int id = Integer.parseInt(words[1]);
                    if (cluster.ids().contains(id) && cluster.node(id) == null) {
                        cluster.start(id);
                        cluster.partition(minority);
                        log("Node " + id + " restarted and is recovering from its log.");
                    }
                }
                case "split" -> {
                    int leader = Math.max(1, cluster.leader());
                    minority = Set.of(leader, leader % NODES + 1);
                    cluster.partition(minority);
                    log("You cut nodes " + leader + " and " + (leader % NODES + 1) + " off from the rest.");
                }
                case "heal" -> {
                    minority = Set.of();
                    cluster.partition(minority);
                    for (int id : cluster.ids()) cluster.start(id);
                    log("Network repaired and every node running.");
                }
                case "traffic" -> traffic = !traffic;
                default -> { }
            }
        }
        respond(exchange, 200, "text/plain", "ok");
    }

    /** Body: the operation, key and value on separate lines. */
    private void keyValue(HttpExchange exchange) throws IOException {
        if (!isFromOurPage(exchange)) return;
        String[] lines = new String(exchange.getRequestBody().readNBytes(10_000), StandardCharsets.UTF_8).split("\n", 3);
        String result;
        try {
            Reply reply;
            synchronized (console) {
                reply = lines[0].equals("put") ? console.put(lines[1], lines[2]) : console.get(lines[1]);
            }
            result = switch (reply.status()) {
                case OK -> lines[0].equals("put") ? "Saved on a majority of nodes." : reply.value();
                case NOT_FOUND -> "No value stored for this key.";
                default -> reply.status().toString();
            };
        } catch (IOException e) {
            result = "Refused: no majority is reachable, so the write cannot be made safe.";
        } catch (InterruptedException e) {
            result = "Interrupted.";
        }
        respond(exchange, 200, "text/plain; charset=utf-8", result);
    }

    /** Other websites cannot set this header without a CORS preflight, which is never granted. */
    private static boolean isFromOurPage(HttpExchange exchange) throws IOException {
        if (exchange.getRequestMethod().equals("POST") && exchange.getRequestHeaders().containsKey("X-Demo")) return true;
        respond(exchange, 403, "text/plain", "forbidden");
        return false;
    }

    private void page(HttpExchange exchange) throws IOException {
        if (!exchange.getRequestURI().getPath().equals("/")) {
            respond(exchange, 404, "text/plain", "not found");
            return;
        }
        try (InputStream in = DemoServer.class.getResourceAsStream("/dashboard.html")) {
            respond(exchange, 200, "text/html; charset=utf-8", new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    private static void respond(HttpExchange exchange, int code, String type, String text) throws IOException {
        try (exchange) {
            byte[] body = text.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", type);
            exchange.sendResponseHeaders(code, body.length == 0 ? -1 : body.length);
            exchange.getResponseBody().write(body);
        }
    }
}
