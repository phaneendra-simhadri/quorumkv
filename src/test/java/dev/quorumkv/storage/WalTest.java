package dev.quorumkv.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.quorumkv.raft.HardState;
import dev.quorumkv.raft.LogEntry;
import dev.quorumkv.raft.Snapshot;
import dev.quorumkv.storage.Wal.Recovered;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;

/** Runs against real files; the simulator covers crashes at every step in between. */
class WalTest {
    @TempDir
    Path directory;
    private Path data;

    @BeforeEach
    void setUp() {
        data = directory.resolve("node");
    }

    private static LogEntry entry(long index, long term) {
        return new LogEntry(index, term, ("entry-" + index + "-" + term).getBytes());
    }

    private interface Session {
        void use(Wal wal) throws IOException;
    }

    private Recovered session(Session session) throws IOException {
        try (RealDisk disk = new RealDisk(data); Wal wal = Wal.open(disk)) {
            Recovered recovered = wal.takeRecovered();
            session.use(wal);
            return recovered;
        }
    }

    private Recovered reopen() throws IOException {
        return session(wal -> { });
    }

    private static List<String> contents(Recovered r) {
        return r.entries().stream().map(e -> new String(e.data())).toList();
    }

    private Path newest(String prefix) throws IOException {
        try (var files = Files.list(data)) {
            return files.filter(p -> p.getFileName().toString().startsWith(prefix)).sorted().toList().getLast();
        }
    }

    @Test
    void recoversWhatWasWritten() throws IOException {
        session(wal -> {
            wal.append(new HardState(3, 1), List.of(entry(1, 2), entry(2, 3)));
            wal.append(new HardState(4, 2), List.of());
        });
        Recovered r = reopen();
        assertEquals(new HardState(4, 2), r.hardState());
        assertEquals(List.of("entry-1-2", "entry-2-3"), contents(r));
    }

    @Test
    void laterEntryReplacesConflictingSuffix() throws IOException {
        session(wal -> {
            wal.append(null, List.of(entry(1, 1), entry(2, 1), entry(3, 1)));
            wal.append(null, List.of(entry(2, 2)));
        });
        assertEquals(List.of("entry-1-1", "entry-2-2"), contents(reopen()));
    }

    @Test
    void everyPossibleTornWriteKeepsTheRecordsBeforeIt() throws IOException {
        session(wal -> wal.append(null, List.of(entry(1, 1), entry(2, 1))));
        Path log = newest("wal-");
        byte[] whole = Files.readAllBytes(log);
        int lastRecord = 8 + 1 + 8 + 8 + 4 + "entry-2-1".length();
        for (int cut = 1; cut <= lastRecord; cut++) {
            Files.write(log, Arrays.copyOf(whole, whole.length - cut));
            assertEquals(List.of("entry-1-1"), contents(reopen()), "cut " + cut + " bytes");
        }
    }

    @Test
    void appendsCleanlyAfterATornWrite() throws IOException {
        session(wal -> wal.append(null, List.of(entry(1, 1))));
        Files.write(newest("wal-"), new byte[] {0, 0, 0, 50, 1, 2, 3}, StandardOpenOption.APPEND);
        session(wal -> wal.append(null, List.of(entry(2, 1))));
        assertEquals(List.of("entry-1-1", "entry-2-1"), contents(reopen()));
    }

    @Test
    void flippedBitIsDetected() throws IOException {
        session(wal -> wal.append(null, List.of(entry(1, 1))));
        Path log = newest("wal-");
        byte[] bytes = Files.readAllBytes(log);
        bytes[bytes.length - 3] ^= 1;
        Files.write(log, bytes);
        assertEquals(List.of(), contents(reopen()));
    }

    @Test
    void snapshotReplacesTheEntriesItCovers() throws IOException {
        session(wal -> {
            wal.append(new HardState(1, 0), List.of(entry(1, 1), entry(2, 1), entry(3, 1)));
            wal.installSnapshot(new Snapshot(2, 1, "state".getBytes()), new HardState(1, 0), List.of(entry(3, 1)));
            wal.append(null, List.of(entry(4, 1)));
        });
        Recovered r = reopen();
        assertEquals(2, r.snapshot().index());
        assertArrayEquals("state".getBytes(), r.snapshot().data());
        assertEquals(List.of("entry-3-1", "entry-4-1"), contents(r));
        try (var files = Files.list(data)) {
            assertEquals(3, files.count(), "one snapshot, one segment and the lock");
        }
    }

    @Test
    void refusesToStartFromACorruptSnapshot() throws IOException {
        session(wal -> wal.installSnapshot(new Snapshot(5, 1, "state".getBytes()), HardState.INITIAL, List.of()));
        Path snapshot = newest("snap-");
        byte[] bytes = Files.readAllBytes(snapshot);
        bytes[bytes.length - 1] ^= 1;
        Files.write(snapshot, bytes);
        assertThrows(IOException.class, this::reopen);
    }

    @Test
    void directoryCannotBeSharedByTwoNodes() throws IOException {
        try (RealDisk first = new RealDisk(data)) {
            assertThrows(IOException.class, () -> new RealDisk(data));
        }
        reopen();
    }
}
