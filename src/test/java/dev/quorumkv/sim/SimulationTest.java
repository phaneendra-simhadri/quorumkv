package dev.quorumkv.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.quorumkv.raft.SafetyRules;
import dev.quorumkv.sim.Simulation.Options;
import dev.quorumkv.sim.Simulation.Result;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.LongStream;

class SimulationTest {
    private static final int SEEDS = Integer.getInteger("seeds", 5_000);

    @Test
    void survivesThousandsOfRandomFailures() {
        List<Result> results = LongStream.rangeClosed(1, SEEDS).parallel()
                .mapToObj(seed -> Simulation.run(seed, Options.standard(SafetyRules.CORRECT))).toList();
        List<String> failures = results.stream().filter(r -> r.violation() != null)
                .map(r -> "seed " + r.seed() + ": " + r.violation()).toList();
        assertEquals(List.of(), failures);

        // Guard against a simulator that passes because it stopped doing anything.
        assertTrue(results.stream().mapToLong(Result::crashes).sum() > 10L * SEEDS);
        assertTrue(results.stream().mapToLong(Result::partitions).sum() > 10L * SEEDS);
        assertTrue(results.stream().mapToLong(Result::snapshotsInstalled).sum() > SEEDS / 2);
    }

    @Test
    void sameSeedReplaysExactly() {
        for (long seed = 1; seed <= 50; seed++) {
            Options options = Options.standard(SafetyRules.CORRECT);
            assertEquals(Simulation.run(seed, options), Simulation.run(seed, options));
        }
    }
}
