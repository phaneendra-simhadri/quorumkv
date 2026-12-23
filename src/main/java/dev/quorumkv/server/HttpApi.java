package dev.quorumkv.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.quorumkv.kv.Command;
import dev.quorumkv.kv.Command.Op;
import dev.quorumkv.kv.Reply;
import dev.quorumkv.kv.Reply.Status;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * The client-facing API. Any node accepts any request; followers forward to the leader.
 *
 * <pre>
 * GET    /kv/{key}                 linearizable read (?stale=true reads the local copy)
 * PUT    /kv/{key}                 set to the request body
 * PUT    /kv/{key}?expect=old      only if the current value is "old"
 * PUT    /kv/{key}?absent=true     only if the key does not exist
 * POST   /kv/{key}?increment=n     add n and return the sum
 * DELETE /kv/{key}
 * GET    /status
 * </pre>
 *
 * <p>With {@code X-Client-Id} and {@code X-Request-Seq} headers a write may be retried any number of
 * times and still happens once.
 */
final class HttpApi implements AutoCloseable {
    static {
        // Without this the JDK server leaves Nagle's algorithm on, adding up to 40 ms to small replies.
        System.setProperty("sun.net.httpserver.nodelay", "true");
    }

    private static final String CLIENT = "X-Client-Id";
    private static final String SEQ = "X-Request-Seq";
    private static final String FORWARDED = "X-Forwarded-By-Node";
    private static final int MAX_BODY = 1 << 20;
    private static final long DEADLINE_NANOS = TimeUnit.SECONDS.toNanos(4);

    private record Answer(int code, String body) {}

    private final KvServer node;
    private final NodeConfig config;
    private final HttpServer server;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final HttpClient forwarder;

    HttpApi(KvServer node, NodeConfig config) throws IOException {
        this.node = node;
        this.config = config;
        this.forwarder = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).executor(executor)
                .connectTimeout(Duration.ofMillis(500)).build();
        this.server = HttpServer.create(new InetSocketAddress(config.self().httpPort()), 1024);
        server.setExecutor(executor);
        server.createContext("/kv/", exchange -> handle(exchange, this::keyValue));
        server.createContext("/status", exchange -> handle(exchange, this::status));
        if (config.chaos()) server.createContext("/chaos/block", exchange -> handle(exchange, this::block));
        server.start();
    }

    private interface Handler {
        Answer answer(HttpExchange exchange) throws Exception;
    }

    private static void handle(HttpExchange exchange, Handler handler) {
        try (exchange) {
            Answer answer;
            try {
                answer = handler.answer(exchange);
            } catch (IllegalArgumentException e) {
                answer = new Answer(400, e.getMessage());
            } catch (TimeoutException e) {
                answer = new Answer(503, "timed out; the outcome is unknown");
            }
            byte[] body = answer.body() == null ? new byte[0] : answer.body().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type",
                    exchange.getRequestURI().getPath().equals("/status") ? "application/json" : "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(answer.code(), body.length == 0 ? -1 : body.length);
            if (body.length > 0) exchange.getResponseBody().write(body);
        } catch (Exception e) {
            // The client hung up or this node is stopping. Closing the exchange is all that is left to do.
        }
    }

    private Answer keyValue(HttpExchange exchange) throws Exception {
        String key = exchange.getRequestURI().getPath().substring("/kv/".length());
        if (key.isEmpty()) throw new IllegalArgumentException("missing key");
        byte[] body = exchange.getRequestBody().readNBytes(MAX_BODY + 1);
        if (body.length > MAX_BODY) return new Answer(413, "values are limited to 1 MiB");
        Map<String, String> query = query(exchange.getRequestURI().getRawQuery());
        Command command = command(exchange, key, query, new String(body, StandardCharsets.UTF_8));
        if (command == null && "true".equals(query.get("stale"))) {
            return answer(node.readLocal(key).get(4, TimeUnit.SECONDS));
        }

        boolean forwarded = exchange.getRequestHeaders().containsKey(FORWARDED);
        // Retrying after an unclear outcome is only safe for reads and for writes that can be recognised.
        boolean retryable = command == null || command.clientId() != 0;
        long deadline = System.nanoTime() + DEADLINE_NANOS;
        while (true) {
            long left = deadline - System.nanoTime();
            if (left <= 0) return new Answer(503, "no leader available");
            Reply reply = (command == null ? node.read(key) : node.write(command)).get(left, TimeUnit.NANOSECONDS);
            if (reply.status() == Status.UNKNOWN && !retryable) return new Answer(503, "the outcome is unknown");
            if (reply.status() != Status.NOT_LEADER && reply.status() != Status.UNKNOWN) return answer(reply);
            if (forwarded || !node.isRunning()) return new Answer(503, "not the leader");
            if (reply.leader() >= 0 && reply.leader() != config.id()) {
                Answer answer = forward(exchange, body, reply.leader(), left, retryable);
                if (answer != null) return answer;
            }
            Thread.sleep(20); // An election is probably under way.
        }
    }

    /** Returns null if the leader did not execute the request, or if trying again is safe. */
    private Answer forward(HttpExchange exchange, byte[] body, int leader, long nanosLeft, boolean retryable)
            throws InterruptedException {
        NodeConfig.Member target = config.members().get(leader);
        var request = HttpRequest.newBuilder(URI.create("http://" + target.host() + ":" + target.httpPort()
                        + exchange.getRequestURI())).timeout(Duration.ofNanos(nanosLeft))
                .header(FORWARDED, Integer.toString(config.id()))
                .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));
        for (String header : new String[] {CLIENT, SEQ}) {
            String value = exchange.getRequestHeaders().getFirst(header);
            if (value != null) request.header(header, value);
        }
        try {
            HttpResponse<String> response = forwarder.send(request.build(), HttpResponse.BodyHandlers.ofString());
            boolean refused = response.statusCode() == 503 && response.body().equals("not the leader");
            if (response.statusCode() == 503 && (retryable || refused)) return null;
            return new Answer(response.statusCode(), response.body());
        } catch (ConnectException e) {
            return null;
        } catch (IOException e) {
            return retryable ? null : new Answer(503, "the outcome is unknown");
        }
    }

    private static Command command(HttpExchange exchange, String key, Map<String, String> query, String body) {
        long client = longHeader(exchange, CLIENT);
        long seq = longHeader(exchange, SEQ);
        return switch (exchange.getRequestMethod()) {
            case "GET" -> null;
            case "DELETE" -> new Command(client, seq, Op.DELETE, key, null, null);
            case "PUT" -> {
                if (query.containsKey("expect")) yield new Command(client, seq, Op.CAS, key, body, query.get("expect"));
                if (query.containsKey("absent")) yield new Command(client, seq, Op.CAS, key, body, null);
                yield new Command(client, seq, Op.PUT, key, body, null);
            }
            case "POST" -> {
                String amount = query.get("increment");
                if (amount == null) throw new IllegalArgumentException("POST needs ?increment=n");
                yield new Command(client, seq, Op.INCREMENT, key, Long.toString(Long.parseLong(amount)), null);
            }
            default -> throw new IllegalArgumentException("unsupported method");
        };
    }

    private static Answer answer(Reply reply) {
        return switch (reply.status()) {
            case OK -> new Answer(200, reply.value());
            case NOT_FOUND -> new Answer(404, null);
            case CONFLICT -> new Answer(409, reply.value());
            case REJECTED -> new Answer(422, reply.value());
            case NOT_LEADER, UNKNOWN -> new Answer(503, "not the leader");
        };
    }

    private Answer status(HttpExchange exchange)
            throws ExecutionException, InterruptedException, TimeoutException {
        KvServer.Status s = node.status(0).get(2, TimeUnit.SECONDS);
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("id", s.id());
        json.put("role", s.role());
        json.put("term", s.term());
        json.put("leader", s.leader());
        json.put("commitIndex", s.commitIndex());
        json.put("appliedIndex", s.appliedIndex());
        json.put("lastIndex", s.lastIndex());
        json.put("snapshotIndex", s.snapshotIndex());
        json.put("keys", s.keys());
        json.put("blockedPeers", s.blockedPeers());
        return new Answer(200, Json.write(json));
    }

    /** POST a comma-separated list of peers to cut off; an empty body heals. */
    private Answer block(HttpExchange exchange) throws IOException {
        if (!exchange.getRequestMethod().equals("POST")) throw new IllegalArgumentException("use POST");
        String body = new String(exchange.getRequestBody().readNBytes(1000), StandardCharsets.UTF_8).trim();
        Set<Integer> peers = body.isEmpty() ? Set.of()
                : Arrays.stream(body.split(",")).map(s -> Integer.parseInt(s.trim())).collect(Collectors.toSet());
        node.blockPeers(peers);
        return new Answer(200, "blocking " + peers);
    }

    private static long longHeader(HttpExchange exchange, String name) {
        String value = exchange.getRequestHeaders().getFirst(name);
        return value == null ? 0 : Long.parseLong(value);
    }

    private static Map<String, String> query(String raw) {
        Map<String, String> result = new HashMap<>();
        if (raw == null) return result;
        for (String pair : raw.split("&")) {
            int equals = pair.indexOf('=');
            String name = equals < 0 ? pair : pair.substring(0, equals);
            String value = equals < 0 ? "" : pair.substring(equals + 1);
            result.put(URLDecoder.decode(name, StandardCharsets.UTF_8), URLDecoder.decode(value, StandardCharsets.UTF_8));
        }
        return result;
    }

    @Override
    public void close() {
        server.stop(0);
        forwarder.shutdownNow();
        executor.shutdownNow();
    }
}
