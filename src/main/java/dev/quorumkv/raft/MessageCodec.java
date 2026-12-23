package dev.quorumkv.raft;

import dev.quorumkv.raft.Message.AppendRequest;
import dev.quorumkv.raft.Message.AppendResponse;
import dev.quorumkv.raft.Message.SnapshotRequest;
import dev.quorumkv.raft.Message.SnapshotResponse;
import dev.quorumkv.raft.Message.VoteRequest;
import dev.quorumkv.raft.Message.VoteResponse;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/** Compact binary wire format. The simulator uses it too, so every simulated message tests it. */
public final class MessageCodec {
    private MessageCodec() {}

    public static byte[] encode(Message message) {
        var bytes = new ByteArrayOutputStream(64);
        try (var out = new DataOutputStream(bytes)) {
            switch (message) {
                case VoteRequest m -> {
                    out.writeByte(1);
                    out.writeLong(m.term());
                    out.writeLong(m.lastIndex());
                    out.writeLong(m.lastTerm());
                    out.writeBoolean(m.preVote());
                }
                case VoteResponse m -> {
                    out.writeByte(2);
                    out.writeLong(m.term());
                    out.writeBoolean(m.granted());
                    out.writeBoolean(m.preVote());
                }
                case AppendRequest m -> {
                    out.writeByte(3);
                    out.writeLong(m.term());
                    out.writeLong(m.prevIndex());
                    out.writeLong(m.prevTerm());
                    out.writeLong(m.commit());
                    out.writeLong(m.readRound());
                    out.writeInt(m.entries().size());
                    for (LogEntry e : m.entries()) writeEntry(out, e);
                }
                case AppendResponse m -> {
                    out.writeByte(4);
                    out.writeLong(m.term());
                    out.writeBoolean(m.success());
                    out.writeLong(m.prevIndex());
                    out.writeLong(m.matchIndex());
                    out.writeLong(m.hintIndex());
                    out.writeLong(m.hintTerm());
                    out.writeLong(m.readRound());
                }
                case SnapshotRequest m -> {
                    out.writeByte(5);
                    out.writeLong(m.term());
                    out.writeLong(m.snapshot().index());
                    out.writeLong(m.snapshot().term());
                    writeBytes(out, m.snapshot().data());
                }
                case SnapshotResponse m -> {
                    out.writeByte(6);
                    out.writeLong(m.term());
                    out.writeLong(m.matchIndex());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    public static Message decode(byte[] bytes) throws IOException {
        var in = new DataInputStream(new ByteArrayInputStream(bytes));
        int type = in.readByte();
        return switch (type) {
            case 1 -> new VoteRequest(in.readLong(), in.readLong(), in.readLong(), in.readBoolean());
            case 2 -> new VoteResponse(in.readLong(), in.readBoolean(), in.readBoolean());
            case 3 -> {
                long term = in.readLong();
                long prevIndex = in.readLong();
                long prevTerm = in.readLong();
                long commit = in.readLong();
                long readRound = in.readLong();
                int count = in.readInt();
                if (count < 0 || count > in.available()) throw new IOException("bad entry count " + count);
                List<LogEntry> entries = new ArrayList<>(count);
                for (int i = 0; i < count; i++) entries.add(readEntry(in));
                yield new AppendRequest(term, prevIndex, prevTerm, entries, commit, readRound);
            }
            case 4 -> new AppendResponse(in.readLong(), in.readBoolean(), in.readLong(), in.readLong(),
                    in.readLong(), in.readLong(), in.readLong());
            case 5 -> new SnapshotRequest(in.readLong(), new Snapshot(in.readLong(), in.readLong(), readBytes(in)));
            case 6 -> new SnapshotResponse(in.readLong(), in.readLong());
            default -> throw new IOException("unknown message type " + type);
        };
    }

    public static void writeEntry(DataOutputStream out, LogEntry e) throws IOException {
        out.writeLong(e.index());
        out.writeLong(e.term());
        writeBytes(out, e.data());
    }

    public static LogEntry readEntry(DataInputStream in) throws IOException {
        return new LogEntry(in.readLong(), in.readLong(), readBytes(in));
    }

    private static void writeBytes(DataOutputStream out, byte[] data) throws IOException {
        out.writeInt(data.length);
        out.write(data);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > in.available()) throw new IOException("bad length " + length);
        return in.readNBytes(length);
    }
}
