package dev.quorumkv.sim;

import dev.quorumkv.kv.Command;
import dev.quorumkv.kv.Reply;

/**
 * One client operation as the client saw it.
 *
 * @param write  null for a read
 * @param end    when the reply arrived, or {@link #PENDING}
 * @param reply  null while pending; the operation may or may not have taken effect
 */
public record Operation(int client, String key, Command write, long start, long end, Reply reply) {
    public static final long PENDING = Long.MAX_VALUE;

    @Override
    public String toString() {
        String what = write == null ? "GET" : write.op() + "(" + (write.expected() == null ? "" : write.expected() + " -> ")
                + (write.value() == null ? "" : write.value()) + ")";
        String result = reply == null ? "no reply" : reply.status() + (reply.value() == null ? "" : " " + reply.value());
        return "client %d  [%d, %s]  %s %s = %s".formatted(client, start, end == PENDING ? "..." : end, what, key, result);
    }
}
