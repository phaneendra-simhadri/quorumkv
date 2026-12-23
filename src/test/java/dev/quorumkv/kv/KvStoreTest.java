package dev.quorumkv.kv;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import dev.quorumkv.kv.Command.Op;
import dev.quorumkv.kv.Reply.Status;
import org.junit.jupiter.api.Test;

class KvStoreTest {
    private final KvStore store = new KvStore(true);

    private Reply apply(long client, long seq, Op op, String value, String expected) {
        return store.apply(Command.decode(new Command(client, seq, op, "k", value, expected).encode()));
    }

    @Test
    void retriedWriteReturnsTheFirstResultWithoutRunningAgain() {
        assertEquals("5", apply(1, 1, Op.INCREMENT, "5", null).value());
        assertEquals("5", apply(1, 1, Op.INCREMENT, "5", null).value());
        assertEquals("5", store.get("k"));
        apply(1, 2, Op.INCREMENT, "5", null);
        assertEquals(Status.REJECTED, apply(1, 1, Op.INCREMENT, "5", null).status());
        assertEquals("10", store.get("k"));
    }

    @Test
    void compareAndSet() {
        assertEquals(Status.OK, apply(0, 0, Op.CAS, "a", null).status());
        assertEquals(Reply.of(Status.CONFLICT, "a"), apply(0, 0, Op.CAS, "b", null));
        assertEquals(Status.OK, apply(0, 0, Op.CAS, "b", "a").status());
        assertEquals("b", store.get("k"));
    }

    @Test
    void incrementRejectsTextAndOverflow() {
        apply(0, 0, Op.PUT, "héllo", null);
        assertEquals(Reply.of(Status.REJECTED, "héllo"), apply(0, 0, Op.INCREMENT, "1", null));
        apply(0, 0, Op.PUT, Long.toString(Long.MAX_VALUE), null);
        assertEquals(Status.REJECTED, apply(0, 0, Op.INCREMENT, "1", null).status());
    }

    @Test
    void snapshotCarriesDataAndSessions() {
        apply(7, 1, Op.INCREMENT, "3", null);
        KvStore copy = new KvStore(true);
        copy.restore(store.serialize());
        assertEquals("3", copy.get("k"));
        assertEquals("3", copy.apply(new Command(7, 1, Op.INCREMENT, "k", "3", null)).value(), "still deduplicated");
        assertArrayEquals(store.serialize(), copy.serialize());
        copy.restore(new byte[0]);
        assertNull(copy.get("k"));
    }
}
