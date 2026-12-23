package dev.quorumkv.kv;

/** @param leader best guess at who leads, or -1; only useful with NOT_LEADER */
public record Reply(Status status, String value, int leader) {
    public enum Status {
        OK,
        NOT_FOUND,
        /** CAS found a different value, returned in {@code value}. */
        CONFLICT,
        /** INCREMENT on something that is not a number, or a sequence number older than the last one seen. */
        REJECTED,
        /** Definitely not executed here; try the leader. */
        NOT_LEADER,
        /** The outcome is unknown. Retry with the same client id and sequence number. */
        UNKNOWN
    }

    public static Reply of(Status status, String value) {
        return new Reply(status, value, -1);
    }
}
