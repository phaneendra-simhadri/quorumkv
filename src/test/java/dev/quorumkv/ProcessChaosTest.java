package dev.quorumkv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.quorumkv.client.KvClient;
import dev.quorumkv.kv.Command;
import dev.quorumkv.kv.Command.Op;
import dev.quorumkv.kv.Reply;
import dev.quorumkv.server.LocalCluster;
import dev.quorumkv.server.NodeConfig.Member;
import dev.quorumkv.sim.LinearizabilityChecker;
import dev.quorumkv.sim.Operation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * What the simulator cannot cover: real processes, sockets and disks. Three JVMs serve concurrent clients
 * while a random one is killed (SIGKILL, or TerminateProcess on Windows) and restarted, over and over.
 */
class ProcessChaosTest {
    private static final int KILLS = Integer.getInteger("kills", 8);

    @TempDir
    Path directory;

    private Process startNode(int id, String members) throws IOException {
        return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m",
                "-cp", Path.of("target", "classes").toAbsolutePath().toString(), "dev.quorumkv.Main", "node",
                "--id", Integer.toString(id), "--members", members, "--data", directory.resolve("n" + id).toString())
                .redirectOutput(directory.resolve("out-" + id + ".log").toFile())
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
    }

    @Test
    @Timeout(180)
    void historyStaysLinearizableWhileProcessesAreKilled() throws Exception {
        Map<Integer, Member> members = LocalCluster.freeMembers(3);
        String spec = members.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue().host() + ":"
                + e.getValue().raftPort() + ":" + e.getValue().httpPort()).collect(Collectors.joining(","));
        List<String> urls = members.values().stream().map(m -> "http://127.0.0.1:" + m.httpPort()).toList();
        Map<Integer, Process> processes = new ConcurrentHashMap<>();
        Queue<Operation> history = new ConcurrentLinkedQueue<>();
        AtomicLong increments = new AtomicLong();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int id : members.keySet()) processes.put(id, startNode(id, spec));
            new KvClient(urls, Duration.ofSeconds(30)).put("ready", "yes");

            boolean[] stop = {false};
            List<Future<?>> clients = IntStream.range(0, 8).<Future<?>>mapToObj(client -> pool.submit(() -> {
                KvClient kv = new KvClient(urls, Duration.ofSeconds(40));
                for (int i = 0; !stop[0]; i++) {
                    // Many keys keep each per-key history short enough to check quickly.
                    step(kv, client, i, history, increments);
                    Thread.sleep(5);
                }
                return null;
            })).toList();

            Random random = new Random();
            for (int i = 0; i < KILLS; i++) {
                Thread.sleep(700 + random.nextInt(800));
                int victim = 1 + random.nextInt(3);
                processes.get(victim).destroyForcibly().waitFor();
                Thread.sleep(random.nextInt(800));
                processes.put(victim, startNode(victim, spec));
            }
            Thread.sleep(1000);
            stop[0] = true;
            for (Future<?> client : clients) client.get();

            Reply total = new KvClient(urls, Duration.ofSeconds(30)).get("total");
            assertEquals(Long.toString(increments.get()), total.value(), "every increment counted exactly once");
        } finally {
            for (Process process : processes.values()) process.destroyForcibly().waitFor();
        }
        assertTrue(history.size() > 1000, "only " + history.size() + " operations ran");
        assertNull(LinearizabilityChecker.findViolation(List.copyOf(history)));
        System.out.printf("%d kills, %d operations, %d increments: linearizable, nothing lost or repeated%n",
                KILLS, history.size(), increments.get());
    }

    private static void step(KvClient kv, int client, int i, Queue<Operation> history, AtomicLong increments)
            throws Exception {
        String key = "key" + i / 20 % 50;
        String value = "c" + client + "-" + i;
        int choice = ThreadLocalRandom.current().nextInt(4);
        long start = System.nanoTime();
        switch (choice) {
            case 0 -> record(history, client, key, new Command(1, 1, Op.PUT, key, value, null), start, kv.put(key, value));
            case 1 -> record(history, client, key, new Command(1, 1, Op.DELETE, key, null, null), start, kv.delete(key));
            case 2 -> {
                kv.increment("total", 1);
                increments.incrementAndGet();
            }
            default -> record(history, client, key, null, start, kv.get(key));
        }
    }

    private static void record(Queue<Operation> history, int client, String key, Command write, long start, Reply reply) {
        history.add(new Operation(client, key, write, start, System.nanoTime(), reply));
    }
}
