package dev.quorumkv.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Random;

class MessageCodecTest {
    @Test
    void roundTripsMessagesWithoutPayload() throws IOException {
        for (Message m : List.of(new Message.VoteRequest(1, 2, 3, true), new Message.VoteResponse(4, true, false),
                new Message.AppendResponse(1, false, 2, 3, 4, 5, 6), new Message.SnapshotResponse(7, 8),
                new Message.AppendRequest(1, 2, 3, List.of(), 4, 5))) {
            assertEquals(m, MessageCodec.decode(MessageCodec.encode(m)));
        }
    }

    /** Whatever arrives on the socket, decoding must fail cleanly instead of allocating gigabytes. */
    @Test
    void damagedMessagesFailWithIoException() throws IOException {
        byte[] valid = MessageCodec.encode(new Message.AppendRequest(1, 2, 3,
                List.of(new LogEntry(3, 1, new byte[] {1, 2, 3})), 4, 5));
        for (int length = 0; length < valid.length; length++) {
            byte[] cut = java.util.Arrays.copyOf(valid, length);
            assertThrows(IOException.class, () -> MessageCodec.decode(cut));
        }
        Random random = new Random(1);
        for (int i = 0; i < 100_000; i++) {
            byte[] noise = new byte[random.nextInt(80)];
            random.nextBytes(noise);
            if (noise.length > 0) noise[0] = (byte) random.nextInt(8);
            try {
                MessageCodec.decode(noise);
            } catch (IOException expected) {
                // The only acceptable failure.
            }
        }
    }
}
