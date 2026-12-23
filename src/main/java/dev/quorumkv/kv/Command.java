package dev.quorumkv.kv;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/**
 * A write to replicate. {@code clientId} and {@code seq} identify it across retries; clientId 0 opts out.
 *
 * @param value    new value for PUT and CAS, or the amount for INCREMENT
 * @param expected for CAS: the value that must be present, or null if the key must be absent
 */
public record Command(long clientId, long seq, Op op, String key, String value, String expected) {
    public enum Op { PUT, DELETE, CAS, INCREMENT }

    private static final Op[] OPS = Op.values();

    public byte[] encode() {
        var bytes = new ByteArrayOutputStream(64);
        try (var out = new DataOutputStream(bytes)) {
            out.writeLong(clientId);
            out.writeLong(seq);
            out.writeByte(op.ordinal());
            writeString(out, key);
            writeString(out, value);
            writeString(out, expected);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    public static Command decode(byte[] bytes) {
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            return new Command(in.readLong(), in.readLong(), OPS[in.readByte()],
                    readString(in), readString(in), readString(in));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static void writeString(DataOutputStream out, String s) throws IOException {
        if (s == null) {
            out.writeInt(-1);
            return;
        }
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(utf8.length);
        out.write(utf8);
    }

    static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        return length < 0 ? null : new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }
}
