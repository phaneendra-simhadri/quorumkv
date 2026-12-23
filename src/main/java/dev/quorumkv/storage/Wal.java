package dev.quorumkv.storage;

import dev.quorumkv.raft.HardState;
import dev.quorumkv.raft.LogEntry;
import dev.quorumkv.raft.MessageCodec;
import dev.quorumkv.raft.Snapshot;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * Write-ahead log plus snapshot files.
 *
 * <p>A record is {@code [length][crc32c][type][payload]}. Each segment is self-contained: it starts with
 * a BASE record (the snapshot it follows) and the current hard state, and it only gets its final name
 * once fully synced. Recovery therefore reads just the newest snapshot and the newest segment.
 *
 * <p>An entry record overwrites any earlier record at the same or a higher index, so truncating a
 * conflicting suffix needs no record of its own.
 */
public final class Wal implements AutoCloseable {
    private static final byte BASE = 1;
    private static final byte HARD_STATE = 2;
    private static final byte ENTRY = 3;
    private static final int HEADER_BYTES = 8;
    private static final String TEMP = ".tmp";

    public record Recovered(HardState hardState, Snapshot snapshot, List<LogEntry> entries) {}

    private final Disk disk;
    private final boolean syncWrites;
    private Recovered recovered;
    private long segment;
    private Disk.Appender appender;

    public static Wal open(Disk disk) throws IOException {
        return open(disk, true);
    }

    /** {@code syncWrites=false} exists only to prove that tests notice a missing fsync. */
    public static Wal open(Disk disk, boolean syncWrites) throws IOException {
        Wal wal = new Wal(disk, syncWrites);
        wal.recover();
        return wal;
    }

    private Wal(Disk disk, boolean syncWrites) {
        this.disk = disk;
        this.syncWrites = syncWrites;
    }

    /** What was on disk at open. Can be taken once so the entries are not held in memory twice. */
    public Recovered takeRecovered() {
        Recovered result = recovered;
        recovered = null;
        return result;
    }

    /** Appends in one write and one fsync, however many entries there are. */
    public void append(HardState hardState, List<LogEntry> entries) throws IOException {
        var buffer = new ByteArrayOutputStream(256);
        if (hardState != null) writeHardState(buffer, hardState);
        for (LogEntry entry : entries) writeEntry(buffer, entry);
        appender.write(buffer.toByteArray());
        if (syncWrites) appender.sync();
    }

    /** Stores a snapshot and starts a new segment holding only the entries after it. */
    public void installSnapshot(Snapshot snapshot, HardState hardState, List<LogEntry> suffix) throws IOException {
        var body = new ByteArrayOutputStream(snapshot.data().length + 32);
        try (var out = new DataOutputStream(body)) {
            out.writeLong(snapshot.index());
            out.writeLong(snapshot.term());
            out.write(snapshot.data());
        }
        var file = new ByteArrayOutputStream(body.size() + HEADER_BYTES);
        writeRecord(file, body.toByteArray());
        writeAtomically(name("snap-", snapshot.index()), file.toByteArray());
        startSegment(snapshot, hardState, suffix);
        for (String old : disk.list()) {
            boolean stale = old.startsWith("snap-") && number(old) < snapshot.index()
                    || old.startsWith("wal-") && number(old) < segment;
            if (stale) disk.delete(old);
        }
    }

    @Override
    public void close() throws IOException {
        if (appender != null) appender.close();
    }

    // ---- Recovery ----

    private void recover() throws IOException {
        long newestSnapshot = 0;
        for (String file : disk.list()) {
            if (file.endsWith(TEMP)) disk.delete(file);
            else if (file.startsWith("snap-")) newestSnapshot = Math.max(newestSnapshot, number(file));
            else if (file.startsWith("wal-")) segment = Math.max(segment, number(file));
        }
        Snapshot snapshot = newestSnapshot == 0 ? Snapshot.EMPTY : readSnapshot(name("snap-", newestSnapshot));
        if (segment == 0) {
            if (newestSnapshot != 0) throw new IOException("snapshot exists but the log is missing");
            startSegment(snapshot, HardState.INITIAL, List.of());
            recovered = new Recovered(HardState.INITIAL, snapshot, List.of());
            return;
        }

        String file = name("wal-", segment);
        byte[] bytes = disk.read(file);
        HardState hardState = HardState.INITIAL;
        long baseIndex = -1;
        long baseTerm = 0;
        List<LogEntry> entries = new ArrayList<>();
        int position = 0;
        while (true) {
            byte[] body = readRecord(bytes, position);
            if (body == null) break;
            position += HEADER_BYTES + body.length;
            var in = new DataInputStream(new ByteArrayInputStream(body));
            switch (in.readByte()) {
                case BASE -> {
                    baseIndex = in.readLong();
                    baseTerm = in.readLong();
                }
                case HARD_STATE -> hardState = new HardState(in.readLong(), in.readInt());
                case ENTRY -> {
                    LogEntry entry = MessageCodec.readEntry(in);
                    int slot = (int) (entry.index() - baseIndex - 1);
                    if (slot < 0 || slot > entries.size()) throw new IOException("gap in " + file);
                    entries.subList(slot, entries.size()).clear();
                    entries.add(entry);
                }
                default -> throw new IOException("unknown record in " + file);
            }
        }
        if (baseIndex < 0) throw new IOException(file + " has no valid header");
        if (baseIndex > snapshot.index()) throw new IOException("snapshot " + baseIndex + " is missing");
        // A crash mid-append leaves a torn record. It was never acknowledged, so cut it off.
        if (position < bytes.length) disk.truncate(file, position);

        if (baseIndex == snapshot.index() && baseTerm == snapshot.term()) {
            appender = disk.append(file);
        } else {
            // Crashed after saving the snapshot but before starting its segment: finish that now.
            int covered = (int) (snapshot.index() - baseIndex);
            boolean continues = covered <= entries.size() && entries.get(covered - 1).term() == snapshot.term();
            entries = continues ? new ArrayList<>(entries.subList(covered, entries.size())) : new ArrayList<>();
            if (hardState.term() < snapshot.term()) hardState = new HardState(snapshot.term(), HardState.NOBODY);
            startSegment(snapshot, hardState, entries);
        }
        recovered = new Recovered(hardState, snapshot, entries);
    }

    private Snapshot readSnapshot(String file) throws IOException {
        byte[] body = readRecord(disk.read(file), 0);
        if (body == null) throw new IOException(file + " is corrupt");
        ByteBuffer buffer = ByteBuffer.wrap(body);
        long index = buffer.getLong();
        long term = buffer.getLong();
        byte[] data = new byte[buffer.remaining()];
        buffer.get(data);
        return new Snapshot(index, term, data);
    }

    // ---- Writing ----

    private void startSegment(Snapshot base, HardState hardState, List<LogEntry> entries) throws IOException {
        var buffer = new ByteArrayOutputStream(256);
        writeRecord(buffer, ByteBuffer.allocate(17).put(BASE).putLong(base.index()).putLong(base.term()).array());
        writeHardState(buffer, hardState);
        for (LogEntry entry : entries) writeEntry(buffer, entry);
        writeAtomically(name("wal-", segment + 1), buffer.toByteArray());
        if (appender != null) appender.close();
        segment++;
        appender = disk.append(name("wal-", segment));
    }

    private void writeAtomically(String name, byte[] bytes) throws IOException {
        String temp = name + TEMP;
        disk.delete(temp);
        try (Disk.Appender out = disk.append(temp)) {
            out.write(bytes);
            out.sync();
        }
        disk.rename(temp, name);
        disk.syncDirectory();
    }

    private static void writeHardState(ByteArrayOutputStream out, HardState hs) {
        writeRecord(out, ByteBuffer.allocate(13).put(HARD_STATE).putLong(hs.term()).putInt(hs.votedFor()).array());
    }

    private static void writeEntry(ByteArrayOutputStream out, LogEntry entry) throws IOException {
        var body = new ByteArrayOutputStream(entry.data().length + 24);
        var data = new DataOutputStream(body);
        data.writeByte(ENTRY);
        MessageCodec.writeEntry(data, entry);
        writeRecord(out, body.toByteArray());
    }

    private static void writeRecord(ByteArrayOutputStream out, byte[] body) {
        out.writeBytes(ByteBuffer.allocate(HEADER_BYTES).putInt(body.length).putInt(checksum(body, 0, body.length)).array());
        out.writeBytes(body);
    }

    /** Returns the record body at {@code position}, or null if it is incomplete or damaged. */
    private static byte[] readRecord(byte[] bytes, int position) {
        if (bytes.length - position < HEADER_BYTES) return null;
        ByteBuffer header = ByteBuffer.wrap(bytes, position, HEADER_BYTES);
        int length = header.getInt();
        int crc = header.getInt();
        int start = position + HEADER_BYTES;
        if (length <= 0 || length > bytes.length - start || checksum(bytes, start, length) != crc) return null;
        byte[] body = new byte[length];
        System.arraycopy(bytes, start, body, 0, length);
        return body;
    }

    private static int checksum(byte[] bytes, int offset, int length) {
        CRC32C crc = new CRC32C();
        crc.update(bytes, offset, length);
        return (int) crc.getValue();
    }

    private static String name(String prefix, long number) {
        return prefix + String.format("%016x", number);
    }

    private static long number(String file) {
        return Long.parseLong(file.substring(file.indexOf('-') + 1).replace(TEMP, ""), 16);
    }
}
