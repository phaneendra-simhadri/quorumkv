package dev.quorumkv.net;

import dev.quorumkv.raft.Message;
import dev.quorumkv.raft.MessageCodec;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/**
 * Best-effort message passing over one outgoing TCP connection per peer. Messages are dropped when a peer
 * is unreachable or slow. That is safe because Raft already assumes an unreliable network and resends.
 */
public final class TcpTransport implements AutoCloseable {
    public record Address(String host, int port) {}

    private static final int MAGIC = 0x514B5631; // "QKV1"
    private static final int MAX_FRAME = 256 << 20;
    private static final int CONNECT_TIMEOUT_MILLIS = 1000;

    private final int id;
    private final BiConsumer<Integer, Message> onMessage;
    private final ServerSocket server;
    private final Map<Integer, BlockingQueue<Message>> queues = new ConcurrentHashMap<>();
    private final List<Thread> threads = new ArrayList<>();
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private volatile Set<Integer> blocked = Set.of();
    private volatile boolean closed;

    public TcpTransport(int id, int port, Map<Integer, Address> peers, BiConsumer<Integer, Message> onMessage)
            throws IOException {
        this.id = id;
        this.onMessage = onMessage;
        this.server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(port));
        peers.forEach((peer, address) -> {
            queues.put(peer, new ArrayBlockingQueue<>(4096));
            threads.add(Thread.ofVirtual().unstarted(() -> writeLoop(peer, address)));
        });
        threads.add(Thread.ofVirtual().unstarted(this::acceptLoop));
        threads.forEach(Thread::start);
    }

    public void send(int to, Message message) {
        if (!blocked.contains(to)) queues.get(to).offer(message);
    }

    /** Fault injection: pretend the network to and from these peers is cut. */
    public void block(Set<Integer> peers) {
        blocked = Set.copyOf(peers);
    }

    public Set<Integer> blocked() {
        return blocked;
    }

    private void writeLoop(int peer, Address address) {
        BlockingQueue<Message> queue = queues.get(peer);
        long backoff = 20;
        while (!closed) {
            try (Socket socket = new Socket()) {
                sockets.add(socket);
                try {
                    socket.setTcpNoDelay(true);
                    socket.connect(new InetSocketAddress(address.host(), address.port()), CONNECT_TIMEOUT_MILLIS);
                    var out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 1 << 16));
                    out.writeInt(MAGIC);
                    out.writeInt(id);
                    out.flush();
                    queue.clear(); // Whatever piled up while disconnected is out of date.
                    backoff = 20;
                    while (!closed) {
                        Message message = queue.poll();
                        if (message == null) {
                            out.flush();
                            message = queue.take();
                        }
                        byte[] bytes = MessageCodec.encode(message);
                        out.writeInt(bytes.length);
                        out.write(bytes);
                    }
                } finally {
                    sockets.remove(socket);
                }
            } catch (IOException e) {
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException stop) {
                    return;
                }
                backoff = Math.min(backoff * 2, 500);
            } catch (InterruptedException stop) {
                return;
            }
        }
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket socket = server.accept();
                sockets.add(socket);
                if (closed) socket.close();
                else Thread.ofVirtual().start(() -> readLoop(socket));
            } catch (IOException e) {
                if (!closed) System.err.println("node " + id + ": accept failed: " + e.getMessage());
            }
        }
    }

    private void readLoop(Socket socket) {
        try (socket) {
            socket.setTcpNoDelay(true);
            var in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 1 << 16));
            if (in.readInt() != MAGIC) return;
            int peer = in.readInt();
            if (!queues.containsKey(peer)) return;
            while (!closed) {
                int length = in.readInt();
                if (length <= 0 || length > MAX_FRAME) throw new IOException("bad frame length " + length);
                byte[] bytes = in.readNBytes(length);
                if (bytes.length < length) return;
                Message message = MessageCodec.decode(bytes);
                if (!blocked.contains(peer)) onMessage.accept(peer, message);
            }
        } catch (IOException e) {
            // The peer went away. It will reconnect when it can.
        } finally {
            sockets.remove(socket);
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        server.close();
        for (Thread thread : threads) thread.interrupt();
        for (Socket socket : sockets) socket.close();
    }
}
