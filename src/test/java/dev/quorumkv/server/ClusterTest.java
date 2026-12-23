package dev.quorumkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.quorumkv.client.KvClient;
import dev.quorumkv.kv.Reply;
import dev.quorumkv.kv.Reply.Status;
import dev.quorumkv.raft.RaftConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;

/** The full stack over real sockets and files. */
@Timeout(60)
class ClusterTest {
    private static final Duration PATIENCE = Duration.ofSeconds(20);
    /** Snapshots every 20 entries, so a node that misses a few writes needs a snapshot to catch up. */
    private static final RaftConfig SMALL = new RaftConfig(25, 5, 8, 1 << 20, 64, 20, 0);

    @TempDir
    Path directory;

    @Test
    void everyOperationWorksThroughEveryNode() throws Exception {
        try (LocalCluster cluster = new LocalCluster(3, directory, RaftConfig.DEFAULT)) {
            for (String url : cluster.urls()) {
                KvClient client = new KvClient(List.of(url), PATIENCE);
                String key = "key with / and ü " + url;
                assertEquals(Status.NOT_FOUND, client.get(key).status());
                assertEquals(Status.OK, client.put(key, "héllo & bye").status());
                assertEquals("héllo & bye", client.get(key).value());
                assertEquals(Reply.of(Status.CONFLICT, "héllo & bye"), client.compareAndSet(key, "x", "y"));
                assertEquals(Status.OK, client.compareAndSet(key, "héllo & bye", "7").status());
                assertEquals("10", client.increment(key, 3).value());
                assertEquals(Status.OK, client.delete(key).status());
                assertEquals(Status.OK, client.compareAndSet(key, null, "").status());
                assertEquals("", client.get(key).value());
            }
        }
    }

    @Test
    void survivesLosingTheLeader() throws Exception {
        try (LocalCluster cluster = new LocalCluster(3, directory, RaftConfig.DEFAULT)) {
            KvClient client = new KvClient(cluster.urls(), PATIENCE);
            client.put("k", "before");
            int old = cluster.awaitLeader();
            cluster.kill(old);
            assertEquals("before", client.get("k").value());
            assertEquals(Status.OK, client.put("k", "after").status());
            assertNotEquals(old, cluster.awaitLeader());
        }
    }

    @Test
    void refusesWritesWithoutAMajority() throws Exception {
        try (LocalCluster cluster = new LocalCluster(3, directory, RaftConfig.DEFAULT)) {
            KvClient client = new KvClient(cluster.urls(), PATIENCE);
            client.put("k", "safe");
            cluster.kill(1);
            cluster.kill(2);
            KvClient impatient = new KvClient(cluster.urls(), Duration.ofSeconds(2));
            assertThrows(IOException.class, () -> impatient.put("k", "must not be acknowledged"));
            cluster.start(1);
            assertEquals(Status.OK, client.put("k", "back").status());
        }
    }

    @Test
    void isolatedLeaderCannotServeStaleReads() throws Exception {
        try (LocalCluster cluster = new LocalCluster(3, directory, RaftConfig.DEFAULT)) {
            KvClient client = new KvClient(cluster.urls(), PATIENCE);
            client.put("k", "old");
            int isolated = cluster.awaitLeader();
            cluster.partition(Set.of(isolated));
            List<String> majority = cluster.ids().stream().filter(id -> id != isolated)
                    .map(id -> cluster.urls().get(id - 1)).toList();
            new KvClient(majority, PATIENCE).put("k", "new");
            KvClient trapped = new KvClient(List.of(cluster.urls().get(isolated - 1)), Duration.ofSeconds(2));
            assertThrows(IOException.class, () -> trapped.get("k"));
            cluster.partition(Set.of());
            assertEquals("new", new KvClient(List.of(cluster.urls().get(isolated - 1)), PATIENCE).get("k").value());
        }
    }

    @Test
    void restartsFromDiskAndCatchesUpFromASnapshot() throws Exception {
        try (LocalCluster cluster = new LocalCluster(3, directory, SMALL)) {
            KvClient client = new KvClient(cluster.urls(), PATIENCE);
            int follower = cluster.awaitLeader() % 3 + 1;
            cluster.kill(follower);
            for (int i = 0; i < 100; i++) client.increment("n", 1);
            cluster.start(follower);
            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (!"100".equals(cluster.node(follower).readLocal("n").get().value()) && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals("100", cluster.node(follower).readLocal("n").get().value());
            for (int id : cluster.ids()) cluster.kill(id);
            for (int id : cluster.ids()) cluster.start(id);
            assertEquals("100", client.get("n").value());
        }
    }
}
