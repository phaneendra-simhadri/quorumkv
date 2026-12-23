package dev.quorumkv.client;

import dev.quorumkv.kv.Reply;
import dev.quorumkv.kv.Reply.Status;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;

/**
 * Hides failures from the application. Each write carries this client's id and a sequence number, so the
 * client can retry on any node until it gets an answer and the write still happens exactly once.
 * Not thread-safe: sequence numbers require one request at a time.
 */
public final class KvClient {
    private static final HttpClient HTTP = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofMillis(500)).build();

    private final List<String> nodes;
    private final Duration patience;
    private final long clientId;
    private long seq;
    private int current;

    public KvClient(List<String> nodes, Duration patience) {
        SecureRandom random = new SecureRandom();
        this.nodes = List.copyOf(nodes);
        this.patience = patience;
        this.clientId = random.nextLong(1, Long.MAX_VALUE);
        this.current = random.nextInt(nodes.size());
    }

    public Reply get(String key) throws IOException, InterruptedException {
        return send("GET", path(key), "");
    }

    public Reply put(String key, String value) throws IOException, InterruptedException {
        seq++;
        return send("PUT", path(key), value);
    }

    /** @param expected null means the key must not exist yet */
    public Reply compareAndSet(String key, String expected, String value) throws IOException, InterruptedException {
        seq++;
        return send("PUT", path(key) + (expected == null ? "?absent=true" : "?expect=" + encode(expected)), value);
    }

    public Reply increment(String key, long amount) throws IOException, InterruptedException {
        seq++;
        return send("POST", path(key) + "?increment=" + amount, "");
    }

    public Reply delete(String key) throws IOException, InterruptedException {
        seq++;
        return send("DELETE", path(key), "");
    }

    private Reply send(String method, String path, String body) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + patience.toNanos();
        IOException last = null;
        while (System.nanoTime() < deadline) {
            HttpRequest request = HttpRequest.newBuilder(URI.create(nodes.get(current) + path))
                    .timeout(Duration.ofSeconds(2))
                    .header("X-Client-Id", Long.toString(clientId)).header("X-Request-Seq", Long.toString(seq))
                    .method(method, HttpRequest.BodyPublishers.ofString(body)).build();
            try {
                HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
                String value = response.body().isEmpty() ? null : response.body();
                switch (response.statusCode()) {
                    case 200 -> { return Reply.of(Status.OK, method.equals("GET") ? response.body() : value); }
                    case 404 -> { return Reply.of(Status.NOT_FOUND, null); }
                    case 409 -> { return Reply.of(Status.CONFLICT, value); }
                    case 422 -> { return Reply.of(Status.REJECTED, value); }
                    case 503 -> last = new IOException(value);
                    default -> throw new IllegalStateException(response.statusCode() + " " + value);
                }
            } catch (IOException e) {
                last = e;
            }
            current = (current + 1) % nodes.size();
            Thread.sleep(10);
        }
        throw new IOException("no answer within " + patience, last);
    }

    private static String path(String key) {
        return "/kv/" + encode(key);
    }

    private static String encode(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
