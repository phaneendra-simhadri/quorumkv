package dev.quorumkv.demo;

import dev.quorumkv.client.KvClient;
import dev.quorumkv.raft.RaftConfig;
import dev.quorumkv.server.LocalCluster;

import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.LongStream;

/** Three nodes on one machine over real HTTP, TCP and fsync. All of them share this machine's CPU and disk. */
public final class Benchmark {
    private static final int WARM_UP_SECONDS = 3;
    private static final int FAILOVERS = 15;

    private Benchmark() {}

    private interface Request {
        void send(KvClient client, int i) throws IOException, InterruptedException;
    }

    public static void run(int seconds) throws Exception {
        try (LocalCluster cluster = new LocalCluster(3, Files.createTempDirectory("quorumkv-bench"), RaftConfig.DEFAULT)) {
            int leader = cluster.awaitLeader();
            List<String> leaderUrl = List.of(cluster.urls().get(leader - 1));
            Request write = (client, i) -> client.put("key" + i % 1000, "value-" + i);
            Request read = (client, i) -> client.get("key" + i % 1000);
            measure(leaderUrl, 64, WARM_UP_SECONDS, write);
            System.out.println("3 nodes, every write fsynced on a majority");
            for (int clients : new int[] {1, 16, 64, 256}) {
                System.out.printf("  writes, %3d clients  %s%n", clients, measure(leaderUrl, clients, seconds, write));
            }
            System.out.printf("  reads,  %3d clients  %s%n", 256, measure(leaderUrl, 256, seconds, read));
            failover(cluster);
        }
    }

    private static String measure(List<String> urls, int clients, int seconds, Request request) throws Exception {
        List<Future<long[]>> futures = new ArrayList<>();
        long end = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int c = 0; c < clients; c++) {
                int offset = c * 7919;
                futures.add(pool.submit(() -> {
                    KvClient client = new KvClient(urls, Duration.ofSeconds(10));
                    LongStream.Builder latencies = LongStream.builder();
                    for (int i = offset; System.nanoTime() < end; i++) {
                        long start = System.nanoTime();
                        request.send(client, i);
                        latencies.add(System.nanoTime() - start);
                    }
                    return latencies.build().toArray();
                }));
            }
        }
        LongStream all = LongStream.empty();
        for (Future<long[]> future : futures) all = LongStream.concat(all, Arrays.stream(future.get()));
        long[] sorted = all.sorted().toArray();
        return "%,7d/s   p50 %6.2f ms   p99 %6.2f ms".formatted(sorted.length / seconds,
                sorted[sorted.length / 2] / 1e6, sorted[(int) (sorted.length * 0.99)] / 1e6);
    }

    /** Time from killing the leader until a client's next write is confirmed. */
    private static void failover(LocalCluster cluster) throws Exception {
        long[] millis = new long[FAILOVERS];
        for (int i = 0; i < FAILOVERS; i++) {
            int leader = cluster.awaitLeader();
            KvClient client = new KvClient(cluster.urls().stream()
                    .filter(url -> !url.equals(cluster.urls().get(leader - 1))).toList(), Duration.ofSeconds(20));
            client.put("failover", "before");
            long start = System.nanoTime();
            cluster.kill(leader);
            client.put("failover", "after");
            millis[i] = (System.nanoTime() - start) / 1_000_000;
            cluster.start(leader);
            Thread.sleep(500);
        }
        Arrays.sort(millis);
        System.out.printf("  failover, %d leader kills  median %d ms, worst %d ms%n",
                FAILOVERS, millis[FAILOVERS / 2], millis[FAILOVERS - 1]);
    }
}
