package dev.quorumkv;

import static org.junit.jupiter.api.Assertions.assertNotNull;

import dev.quorumkv.raft.SafetyRules;
import dev.quorumkv.sim.Simulation;
import dev.quorumkv.sim.Simulation.Options;
import dev.quorumkv.sim.Simulation.Result;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.LongStream;
import java.util.stream.Stream;

/**
 * Tests the tests: break one safety rule at a time and require the simulator to notice. If a planted bug
 * survives, passing simulations would say nothing about that rule.
 */
class PlantedBugsTest {
    private static final int SEEDS = 20_000;

    static Map<String, SafetyRules> bugs() {
        Map<String, SafetyRules> bugs = new LinkedHashMap<>();
        bugs.put("leader commits entries from older terms directly", new SafetyRules() {
            @Override
            public boolean leaderMayCommit(long entryTerm, long currentTerm) {
                return true;
            }
        });
        bugs.put("votes go to candidates with incomplete logs", new SafetyRules() {
            @Override
            public boolean candidateIsUpToDate(long theirTerm, long theirIndex, long ourTerm, long ourIndex) {
                return true;
            }
        });
        bugs.put("follower commits entries it has not verified", new SafetyRules() {
            @Override
            public long followerCommit(long leaderCommit, long lastVerified, long lastIndex) {
                return Math.min(leaderCommit, lastIndex);
            }
        });
        bugs.put("leader reads without confirming it still leads", new SafetyRules() {
            @Override
            public boolean readsConfirmLeadership() {
                return false;
            }
        });
        bugs.put("new leader reads before committing in its term", new SafetyRules() {
            @Override
            public boolean readsWaitForCommitInTerm() {
                return false;
            }
        });
        bugs.put("votes are forgotten on restart", new SafetyRules() {
            @Override
            public boolean persistsVotes() {
                return false;
            }
        });
        bugs.put("log writes are not fsynced", new SafetyRules() {
            @Override
            public boolean syncsLogWrites() {
                return false;
            }
        });
        bugs.put("retried writes are applied twice", new SafetyRules() {
            @Override
            public boolean deduplicatesRetries() {
                return false;
            }
        });
        return bugs;
    }

    @TestFactory
    Stream<DynamicTest> everyPlantedBugIsCaught() {
        return bugs().entrySet().stream().map(bug -> DynamicTest.dynamicTest(bug.getKey(), () -> {
            Result caught = LongStream.rangeClosed(1, SEEDS).parallel()
                    .mapToObj(seed -> Simulation.run(seed, Options.standard(bug.getValue())))
                    .filter(result -> result.violation() != null)
                    .findAny().orElse(null);
            assertNotNull(caught, "no violation in " + SEEDS + " runs");
            System.out.printf("caught '%s' with seed %d: %s%n", bug.getKey(), caught.seed(),
                    caught.violation().lines().findFirst().orElseThrow());
        }));
    }
}
