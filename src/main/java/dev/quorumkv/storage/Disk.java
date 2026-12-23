package dev.quorumkv.storage;

import java.io.IOException;
import java.util.List;

/**
 * The few file operations the log needs. {@link RealDisk} uses the operating system; the simulator's
 * disk loses and tears whatever was not synced, which is what a power cut does.
 */
public interface Disk {
    List<String> list() throws IOException;

    byte[] read(String name) throws IOException;

    /** Opens for appending, creating the file if needed. */
    Appender append(String name) throws IOException;

    void truncate(String name, long length) throws IOException;

    /** Atomically replaces {@code to}. Durable only after {@link #syncDirectory}. */
    void rename(String from, String to) throws IOException;

    void delete(String name) throws IOException;

    /** Makes earlier creates, renames and deletes survive a power cut. */
    void syncDirectory() throws IOException;

    interface Appender extends AutoCloseable {
        void write(byte[] bytes) throws IOException;

        void sync() throws IOException;

        @Override
        void close() throws IOException;
    }
}
