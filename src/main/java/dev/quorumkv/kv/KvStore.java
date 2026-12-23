package dev.quorumkv.kv;

import dev.quorumkv.kv.Reply.Status;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * The replicated state machine. It must be deterministic: every replica applies the same commands in the
 * same order and has to end up identical, including which client sessions it has forgotten.
 */
public final class KvStore {
    private static final int MAX_SESSIONS = 10_000;

    private record Session(long seq, Reply reply) {}

    private final boolean deduplicate;
    private final TreeMap<String, String> data = new TreeMap<>();
    /** Last write per client, least recently active first. */
    private final LinkedHashMap<Long, Session> sessions = new LinkedHashMap<>();

    public KvStore(boolean deduplicate) {
        this.deduplicate = deduplicate;
    }

    public String get(String key) {
        return data.get(key);
    }

    public int size() {
        return data.size();
    }

    public Reply apply(Command c) {
        if (!deduplicate || c.clientId() == 0) return execute(c);
        Session last = sessions.get(c.clientId());
        if (last != null && c.seq() == last.seq()) return last.reply();
        if (last != null && c.seq() < last.seq()) return Reply.of(Status.REJECTED, null);
        Reply reply = execute(c);
        sessions.remove(c.clientId());
        sessions.put(c.clientId(), new Session(c.seq(), reply));
        if (sessions.size() > MAX_SESSIONS) sessions.remove(sessions.firstEntry().getKey());
        return reply;
    }

    private Reply execute(Command c) {
        String current = data.get(c.key());
        return switch (c.op()) {
            case PUT -> {
                data.put(c.key(), c.value());
                yield Reply.of(Status.OK, null);
            }
            case DELETE -> {
                data.remove(c.key());
                yield Reply.of(current == null ? Status.NOT_FOUND : Status.OK, null);
            }
            case CAS -> {
                boolean matches = current == null ? c.expected() == null : current.equals(c.expected());
                if (!matches) yield Reply.of(Status.CONFLICT, current);
                data.put(c.key(), c.value());
                yield Reply.of(Status.OK, null);
            }
            case INCREMENT -> {
                try {
                    long sum = Math.addExact(current == null ? 0 : Long.parseLong(current), Long.parseLong(c.value()));
                    data.put(c.key(), Long.toString(sum));
                    yield Reply.of(Status.OK, Long.toString(sum));
                } catch (NumberFormatException | ArithmeticException e) {
                    yield Reply.of(Status.REJECTED, current);
                }
            }
        };
    }

    public byte[] serialize() {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(data.size());
            for (Map.Entry<String, String> e : data.entrySet()) {
                Command.writeString(out, e.getKey());
                Command.writeString(out, e.getValue());
            }
            out.writeInt(sessions.size());
            for (Map.Entry<Long, Session> e : sessions.entrySet()) {
                out.writeLong(e.getKey());
                out.writeLong(e.getValue().seq());
                out.writeByte(e.getValue().reply().status().ordinal());
                Command.writeString(out, e.getValue().reply().value());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    public void restore(byte[] bytes) {
        data.clear();
        sessions.clear();
        if (bytes.length == 0) return;
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            for (int n = in.readInt(); n > 0; n--) data.put(Command.readString(in), Command.readString(in));
            for (int n = in.readInt(); n > 0; n--) {
                long client = in.readLong();
                long seq = in.readLong();
                Status status = Status.values()[in.readByte()];
                sessions.put(client, new Session(seq, Reply.of(status, Command.readString(in))));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
