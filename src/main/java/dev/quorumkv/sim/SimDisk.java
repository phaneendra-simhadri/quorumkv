package dev.quorumkv.sim;

import dev.quorumkv.storage.Disk;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;

/**
 * A disk that behaves as badly as the POSIX contract allows. On a crash, unsynced bytes survive as a
 * random prefix, possibly corrupted, and unsynced directory changes survive only up to a random point.
 */
final class SimDisk implements Disk {
    /** Thrown in the middle of an operation to model the machine dying right there. */
    static final class Crash extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Crash() {
            super("simulated crash", null, false, false);
        }
    }

    private static final class FileData {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        int synced;
    }

    private interface DirectoryChange {
        void applyTo(TreeMap<String, FileData> directory);
    }

    private final Random random;
    private TreeMap<String, FileData> live = new TreeMap<>();
    private final TreeMap<String, FileData> durable = new TreeMap<>();
    private final List<DirectoryChange> unsynced = new ArrayList<>();
    private int stepsUntilCrash = -1;

    SimDisk(Random random) {
        this.random = random;
    }

    /** Dies after {@code steps} more disk operations or message sends. */
    void crashAfter(int steps) {
        stepsUntilCrash = steps;
    }

    void step() {
        if (stepsUntilCrash >= 0 && stepsUntilCrash-- == 0) throw new Crash();
    }

    /** Throws away whatever a power cut would. */
    void loseUnsynced() {
        stepsUntilCrash = -1;
        int surviving = unsynced.isEmpty() ? 0 : random.nextInt(unsynced.size() + 1);
        for (DirectoryChange change : unsynced.subList(0, surviving)) change.applyTo(durable);
        unsynced.clear();
        live = new TreeMap<>(durable);
        for (FileData file : live.values()) {
            byte[] all = file.bytes.toByteArray();
            int tail = all.length - file.synced;
            int kept = file.synced + (tail == 0 ? 0 : random.nextInt(tail + 1));
            if (kept > file.synced && random.nextBoolean()) {
                all[file.synced + random.nextInt(kept - file.synced)] ^= (byte) (1 + random.nextInt(255));
            }
            file.bytes = new ByteArrayOutputStream();
            file.bytes.write(all, 0, kept);
            file.synced = kept;
        }
    }

    private void change(DirectoryChange change) {
        step();
        change.applyTo(live);
        unsynced.add(change);
    }

    private FileData file(String name) throws IOException {
        FileData file = live.get(name);
        if (file == null) throw new NoSuchFileException(name);
        return file;
    }

    @Override
    public List<String> list() {
        return List.copyOf(live.keySet());
    }

    @Override
    public byte[] read(String name) throws IOException {
        return file(name).bytes.toByteArray();
    }

    @Override
    public Appender append(String name) throws IOException {
        if (!live.containsKey(name)) {
            FileData created = new FileData();
            change(directory -> directory.put(name, created));
        }
        FileData file = file(name);
        return new Appender() {
            @Override
            public void write(byte[] bytes) {
                step();
                file.bytes.writeBytes(bytes);
            }

            @Override
            public void sync() {
                step();
                file.synced = file.bytes.size();
            }

            @Override
            public void close() {}
        };
    }

    @Override
    public void truncate(String name, long length) throws IOException {
        step();
        FileData file = file(name);
        byte[] all = file.bytes.toByteArray();
        file.bytes = new ByteArrayOutputStream();
        file.bytes.write(all, 0, (int) length);
        file.synced = (int) length;
    }

    @Override
    public void rename(String from, String to) throws IOException {
        file(from);
        change(directory -> {
            FileData moved = directory.remove(from);
            if (moved != null) directory.put(to, moved);
        });
    }

    @Override
    public void delete(String name) {
        if (live.containsKey(name)) change(directory -> directory.remove(name));
    }

    @Override
    public void syncDirectory() {
        step();
        for (DirectoryChange change : unsynced) change.applyTo(durable);
        unsynced.clear();
    }
}
