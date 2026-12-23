package dev.quorumkv.sim;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.quorumkv.kv.Command;
import dev.quorumkv.kv.Command.Op;
import dev.quorumkv.kv.Reply;
import dev.quorumkv.kv.Reply.Status;
import org.junit.jupiter.api.Test;

import java.util.List;

/** Hand-made histories with known answers, so the checker itself is not taken on trust. */
class LinearizabilityCheckerTest {
    private static Operation put(String value, long start, long end) {
        return op(new Command(1, 1, Op.PUT, "k", value, null), start, end, Status.OK, null);
    }

    private static Operation get(String value, long start, long end) {
        return op(null, start, end, value == null ? Status.NOT_FOUND : Status.OK, value);
    }

    private static Operation increment(String result, long start, long end) {
        return op(new Command(1, 1, Op.INCREMENT, "k", "1", null), start, end, Status.OK, result);
    }

    private static Operation op(Command write, long start, long end, Status status, String value) {
        Reply reply = end == Operation.PENDING ? null : Reply.of(status, value);
        return new Operation(0, "k", write, start, end, reply);
    }

    private static boolean check(Operation... ops) {
        return LinearizabilityChecker.isLinearizable(List.of(ops));
    }

    @Test
    void acceptsSequentialHistory() {
        assertTrue(check(get(null, 0, 1), put("a", 2, 3), get("a", 4, 5)));
    }

    @Test
    void rejectsStaleRead() {
        assertFalse(check(put("a", 0, 1), put("b", 2, 3), get("a", 4, 5)));
    }

    @Test
    void readDuringWriteMaySeeEitherValue() {
        assertTrue(check(put("a", 0, 1), put("b", 2, 10), get("a", 3, 4)));
        assertTrue(check(put("a", 0, 1), put("b", 2, 10), get("b", 3, 4)));
    }

    @Test
    void valueMayNotFlickerBackAfterBeingSeen() {
        assertFalse(check(put("a", 0, 1), put("b", 2, 10), get("b", 3, 4), get("a", 5, 6)));
    }

    @Test
    void lostWriteIsRejected() {
        assertFalse(check(put("a", 0, 1), get(null, 2, 3)));
    }

    @Test
    void unansweredWriteMayTakeEffectLateOrNever() {
        assertTrue(check(put("a", 0, Operation.PENDING), get(null, 1, 2), get("a", 3, 4)));
        assertTrue(check(put("a", 0, Operation.PENDING), get(null, 1, 2), get(null, 3, 4)));
        assertFalse(check(put("a", 0, Operation.PENDING), get("a", 1, 2), get(null, 3, 4)));
    }

    @Test
    void doubleAppliedIncrementIsRejected() {
        assertTrue(check(increment("1", 0, 1), increment("2", 2, 3)));
        assertFalse(check(increment("1", 0, 1), increment("3", 2, 3)));
    }

    @Test
    void compareAndSetConflictMustReportTheRealValue() {
        Command cas = new Command(1, 1, Op.CAS, "k", "c", "x");
        assertTrue(check(put("a", 0, 1), op(cas, 2, 3, Status.CONFLICT, "a")));
        assertFalse(check(put("a", 0, 1), op(cas, 2, 3, Status.CONFLICT, "z")));
        assertFalse(check(put("a", 0, 1), op(cas, 2, 3, Status.OK, null)));
    }
}
