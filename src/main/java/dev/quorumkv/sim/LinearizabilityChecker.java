package dev.quorumkv.sim;

import dev.quorumkv.kv.Reply;
import dev.quorumkv.kv.Reply.Status;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * Decides whether a history could have come from a single, unreplicated copy of the data.
 *
 * <p>This is the Wing and Gong search with Lowe's memoisation, the algorithm behind Porcupine and Knossos.
 * It looks for an order of operations that respects real time and explains every reply. Keys are
 * independent, so each is checked alone. The model of what operations do is deliberately written
 * separately from {@code KvStore}: sharing code would mean sharing bugs.
 */
public final class LinearizabilityChecker {
    private LinearizabilityChecker() {}

    /** Returns the history of the first key that cannot be explained, or null if all is well. */
    public static List<Operation> findViolation(List<Operation> history) {
        Map<String, List<Operation>> byKey = new TreeMap<>();
        for (Operation op : history) byKey.computeIfAbsent(op.key(), k -> new ArrayList<>()).add(op);
        for (List<Operation> ops : byKey.values()) {
            if (!isLinearizable(ops)) return ops;
        }
        return null;
    }

    /** A call or a return, linked in time order. */
    private static final class Event {
        final int id;
        final Operation op;
        final boolean isCall;
        Event matchingReturn;
        Event previous;
        Event next;

        Event(int id, Operation op, boolean isCall) {
            this.id = id;
            this.op = op;
            this.isCall = isCall;
        }

        long time() {
            return isCall ? op.start() : op.end();
        }

        void unlink() {
            previous.next = next;
            if (next != null) next.previous = previous;
        }

        void relink() {
            previous.next = this;
            if (next != null) next.previous = this;
        }
    }

    private record Visited(BitSet done, String value) {}

    private record Choice(Event call, String valueBefore) {}

    static boolean isLinearizable(List<Operation> ops) {
        List<Event> events = new ArrayList<>();
        for (int i = 0; i < ops.size(); i++) {
            Event call = new Event(i, ops.get(i), true);
            call.matchingReturn = new Event(i, ops.get(i), false);
            events.add(call);
            events.add(call.matchingReturn);
        }
        // On a tie calls come first: operations that touch in time count as concurrent.
        events.sort(Comparator.comparingLong(Event::time).thenComparing(e -> !e.isCall));
        Event head = new Event(-1, null, false);
        Event tail = head;
        for (Event e : events) {
            tail.next = e;
            e.previous = tail;
            tail = e;
        }

        String value = null;
        BitSet done = new BitSet(ops.size());
        Set<Visited> visited = new HashSet<>();
        ArrayDeque<Choice> choices = new ArrayDeque<>();
        Event event = head.next;
        while (event != null) {
            if (event.isCall) {
                if (explains(event.op, value)) {
                    String after = valueAfter(event.op, value);
                    BitSet nowDone = (BitSet) done.clone();
                    nowDone.set(event.id);
                    if (visited.add(new Visited(nowDone, after))) {
                        choices.push(new Choice(event, value));
                        value = after;
                        done = nowDone;
                        event.unlink();
                        event.matchingReturn.unlink();
                        event = head.next;
                        continue;
                    }
                }
                event = event.next;
            } else {
                // Returns are ordered by time, so once a pending one is first, only pending ones remain.
                if (event.op.end() == Operation.PENDING) return true;
                // This operation finished before anything left could start, yet nothing explains it.
                if (choices.isEmpty()) return false;
                Choice undo = choices.pop();
                value = undo.valueBefore();
                done = (BitSet) done.clone();
                done.clear(undo.call().id);
                undo.call().matchingReturn.relink();
                undo.call().relink();
                event = undo.call().next;
            }
        }
        return true;
    }

    /** Could {@code op} have produced its reply if the key held {@code value}? */
    private static boolean explains(Operation op, String value) {
        Reply reply = op.reply();
        if (reply == null) return true;
        if (op.write() == null) {
            return value == null ? reply.status() == Status.NOT_FOUND
                    : reply.status() == Status.OK && value.equals(reply.value());
        }
        return switch (op.write().op()) {
            case PUT -> reply.status() == Status.OK;
            case DELETE -> reply.status() == (value == null ? Status.NOT_FOUND : Status.OK);
            case CAS -> Objects.equals(value, op.write().expected()) ? reply.status() == Status.OK
                    : reply.status() == Status.CONFLICT && Objects.equals(value, reply.value());
            case INCREMENT -> reply.status() == Status.OK && valueAfter(op, value).equals(reply.value());
        };
    }

    private static String valueAfter(Operation op, String value) {
        if (op.write() == null) return value;
        return switch (op.write().op()) {
            case PUT -> op.write().value();
            case DELETE -> null;
            case CAS -> Objects.equals(value, op.write().expected()) ? op.write().value() : value;
            case INCREMENT -> Long.toString((value == null ? 0 : Long.parseLong(value)) + Long.parseLong(op.write().value()));
        };
    }
}
