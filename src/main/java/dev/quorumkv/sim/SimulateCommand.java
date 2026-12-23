package dev.quorumkv.sim;

import dev.quorumkv.raft.SafetyRules;
import dev.quorumkv.sim.Simulation.Options;
import dev.quorumkv.sim.Simulation.Result;

import java.util.stream.LongStream;

/** {@code simulate [count] [firstSeed]} runs many seeds; {@code simulate --trace <seed>} replays one. */
public final class SimulateCommand {
    private SimulateCommand() {}

    public static int run(String[] args) {
        if (args.length == 2 && args[0].equals("--trace")) {
            Options options = Options.standard(SafetyRules.CORRECT);
            Result result = Simulation.run(Long.parseLong(args[1]), new Options(options.clients(), options.opsPerClient(),
                    options.rules(), System.out::println));
            System.out.println(result.violation() == null ? "PASS " + result : "FAIL " + result.violation());
            return result.violation() == null ? 0 : 1;
        }
        int count = args.length > 0 ? Integer.parseInt(args[0]) : 1000;
        long first = args.length > 1 ? Long.parseLong(args[1]) : 1;
        long started = System.nanoTime();
        Totals totals = LongStream.range(first, first + count).parallel()
                .mapToObj(seed -> Simulation.run(seed, Options.standard(SafetyRules.CORRECT)))
                .peek(r -> {
                    if (r.violation() != null) System.out.println("FAIL seed " + r.seed() + ": " + r.violation());
                })
                .map(Totals::of).reduce(Totals.ZERO, Totals::plus);
        System.out.printf("%,d runs, %,d failed, %.1f s%n", count, totals.failures(), (System.nanoTime() - started) / 1e9);
        System.out.printf("%.1f hours of virtual time, %,d client operations, %,d messages%n",
                totals.micros() / 3.6e9, totals.operations(), totals.messages());
        System.out.printf("%,d crashes, %,d partitions, %,d elections, %,d snapshot transfers%n",
                totals.crashes(), totals.partitions(), totals.elections(), totals.snapshots());
        return totals.failures() == 0 ? 0 : 1;
    }

    private record Totals(long failures, long micros, long operations, long messages, long crashes,
                          long partitions, long elections, long snapshots) {
        static final Totals ZERO = new Totals(0, 0, 0, 0, 0, 0, 0, 0);

        static Totals of(Result r) {
            return new Totals(r.violation() == null ? 0 : 1, r.virtualMicros(), r.operations(), r.messages(),
                    r.crashes(), r.partitions(), r.elections(), r.snapshotsInstalled());
        }

        Totals plus(Totals o) {
            return new Totals(failures + o.failures, micros + o.micros, operations + o.operations, messages + o.messages,
                    crashes + o.crashes, partitions + o.partitions, elections + o.elections, snapshots + o.snapshots);
        }
    }
}
