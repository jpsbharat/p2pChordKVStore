package com.p2p.chord.net;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedSelectorException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

public class NioServer implements AutoCloseable {
    private static final long SHUTDOWN_TIMEOUT_MS = 5_000;

    private final Selector selector;
    private final ServerSocketChannel serverChannel;
    // Must not be a small fixed-size pool: FIND_SUCCESSOR handlers forward the lookup to another node and block on
    // the reply. With a fixed pool, concurrent lookups can occupy every worker on every node while each waits for
    // another node's (equally exhausted) pool, deadlocking the whole ring. Forwarding chains are finite (each hop is
    // strictly closer to the target id), so an elastic pool always makes progress; idle threads expire after 60s.
    private final ExecutorService workers = Executors.newCachedThreadPool();
    private final Function<Frame, Frame> requestHandler;
    private volatile boolean running = true;
    private boolean closed;      // guarded by this
    private Thread loopThread;   // guarded by this

    public NioServer(int port, Function<Frame, Frame> requestHandler) throws IOException {
        this.requestHandler = requestHandler;
        this.selector = Selector.open();
        this.serverChannel = ServerSocketChannel.open();
        this.serverChannel.configureBlocking(false);
        this.serverChannel.bind(new InetSocketAddress(port));
        this.serverChannel.register(selector, SelectionKey.OP_ACCEPT);
    }

    public synchronized void start() {
        if (closed) throw new IllegalStateException("Server already closed");
        if (loopThread != null) throw new IllegalStateException("Server already started");
        loopThread = new Thread(this::eventLoop, "chord-nio-selector");
        loopThread.start();
    }

    /**
     * The selector thread is the only thread that touches the selector once started, including closing it.
     * {@link #close()} merely flips {@code running}, wakes the selector and waits for this loop to exit, so the
     * selector can never be closed underneath an in-progress {@code select()/selectedKeys()} call.
     */
    private void eventLoop() {
        try {
            while (running) {
                selector.select();
                if (!running) break;
                Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
                while (keys.hasNext()) {
                    SelectionKey key = keys.next();
                    keys.remove();
                    if (!key.isValid()) continue;
                    if (key.isAcceptable()) handleAccept();
                    else if (key.isReadable()) handleRead(key);
                }
            }
        } catch (IOException e) {
            if (running) e.printStackTrace();
        } finally {
            releaseResources();
        }
    }

    private void handleAccept() throws IOException {
        SocketChannel client = serverChannel.accept();
        if (client != null) {
            client.configureBlocking(false);
            client.register(selector, SelectionKey.OP_READ, ByteBuffer.allocate(65536));
        }
    }

    private void handleRead(SelectionKey key) {
        SocketChannel channel = (SocketChannel) key.channel();
        ByteBuffer readBuf = (ByteBuffer) key.attachment();
        try {
            int bytesRead = channel.read(readBuf);
            if (bytesRead == -1) {
                channel.close();
                return;
            }
            readBuf.flip();
            while (readBuf.remaining() >= Frame.HEADER_SIZE) {
                readBuf.mark();
                byte magic = readBuf.get();
                if (magic != Frame.MAGIC) {
                    channel.close();
                    return;
                }
                MessageType type = MessageType.fromCode(readBuf.get());
                long corrId = readBuf.getLong();
                int len = readBuf.getInt();
                if (readBuf.remaining() < len) {
                    readBuf.reset();
                    break;
                }
                byte[] payload = new byte[len];
                readBuf.get(payload);
                Frame req = new Frame(type, corrId, payload);
                workers.submit(() -> {
                    Frame resp = requestHandler.apply(req);
                    if (resp != null) {
                        try {
                            ByteBuffer out = resp.encode();
                            synchronized (channel) {
                                while (out.hasRemaining()) channel.write(out);
                            }
                        } catch (IOException ignored) {
                        }
                    }
                });
            }
            readBuf.compact();
        } catch (IOException e) {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
        }
    }

    @Override
    public void close() {
        Thread loop;
        synchronized (this) {
            if (closed) return;
            closed = true;
            running = false;
            loop = loopThread;
        }
        if (loop == null) {
            // Never started: no selector thread exists that could own the cleanup.
            releaseResources();
            return;
        }
        selector.wakeup();
        if (loop != Thread.currentThread()) {
            try {
                loop.join(SHUTDOWN_TIMEOUT_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Closes every registered channel (listener + accepted connections), the selector and the worker pool. */
    private void releaseResources() {
        try {
            for (SelectionKey key : selector.keys()) {
                closeQuietly(key.channel());
            }
        } catch (ClosedSelectorException ignored) {
            // already released
        }
        closeQuietly(serverChannel);
        closeQuietly(selector);
        workers.shutdownNow();
    }

    private static void closeQuietly(Closeable c) {
        try {
            c.close();
        } catch (IOException ignored) {
        }
    }
}
