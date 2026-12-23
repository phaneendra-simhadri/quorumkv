package dev.quorumkv;

import dev.quorumkv.demo.Benchmark;
import dev.quorumkv.demo.DemoServer;
import dev.quorumkv.raft.RaftConfig;
import dev.quorumkv.server.KvServer;
import dev.quorumkv.server.NodeConfig;
import dev.quorumkv.sim.SimulateCommand;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class Main {
    private static final String USAGE = """
            QuorumKV, a fault-tolerant key-value database

              demo      [port]                run 5 nodes with a live dashboard on http://localhost:8080
              node      --id 1 --members 1=host:raftPort:httpPort,2=... --data dir [--chaos]
              simulate  [runs] [firstSeed]    test random failures on a virtual clock
              simulate  --trace <seed>        replay one run and print what happened
              bench     [seconds]             measure throughput, latency and failover on this machine
            """;

    private Main() {}

    public static void main(String[] args) throws Exception {
        avoidWindowsTempSockets();
        String[] rest = args.length == 0 ? args : Arrays.copyOfRange(args, 1, args.length);
        switch (args.length == 0 ? "help" : args[0]) {
            case "node" -> runNode(rest);
            case "demo" -> DemoServer.run(rest.length > 0 ? Integer.parseInt(rest[0]) : 8080);
            case "bench" -> {
                Benchmark.run(rest.length > 0 ? Integer.parseInt(rest[0]) : 10);
                System.exit(0);
            }
            case "simulate" -> System.exit(SimulateCommand.run(rest));
            default -> System.out.print(USAGE);
        }
    }

    /**
     * On Windows the JDK's selectors talk through a Unix socket in the temp directory, which fails with
     * "Unable to establish loopback connection" on machines where that directory does not support one.
     * The public profile has a short path and works. Must run before any networking class loads.
     */
    private static void avoidWindowsTempSockets() {
        String property = "jdk.net.unixdomain.tmpdir";
        String shared = System.getenv("PUBLIC");
        if (System.getProperty("os.name").startsWith("Windows") && shared != null && System.getProperty(property) == null) {
            System.setProperty(property, shared);
        }
    }

    private static void runNode(String[] args) throws Exception {
        Map<String, String> options = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--chaos")) options.put("--chaos", "true");
            else if (i + 1 < args.length) options.put(args[i], args[++i]);
        }
        if (!options.keySet().containsAll(List.of("--id", "--members", "--data"))) {
            System.err.print(USAGE);
            System.exit(2);
        }
        int id = Integer.parseInt(options.get("--id"));
        NodeConfig config = new NodeConfig(id, NodeConfig.parseMembers(options.get("--members")),
                Path.of(options.get("--data")), RaftConfig.DEFAULT, options.containsKey("--chaos"));
        if (config.self() == null) throw new IllegalArgumentException("--members does not include node " + id);
        KvServer server = new KvServer(config);
        System.out.println("node " + id + " serving http on port " + config.self().httpPort());
        server.awaitStop();
        System.exit(1); // A node only stops by itself after a fatal disk error.
    }
}
