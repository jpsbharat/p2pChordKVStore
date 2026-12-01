package com.p2p.chord.net;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

public class NioServer implements AutoCloseable {
    private final Selector selector;
    private final ServerSocketChannel serverChannel;
    private final ExecutorService workers = Executors.newFixedThreadPool(4);
    private final Function<Frame, Frame> requestHandler;
    private volatile boolean running = true;

    public NioServer(int port, Function<Frame, Frame> requestHandler) throws IOException {
        this.requestHandler = requestHandler;
        this.selector = Selector.open();
        this.serverChannel = ServerSocketChannel.open();
        this.serverChannel.configureBlocking(false);
        this.serverChannel.bind(new InetSocketAddress(port));
        this.serverChannel.register(selector, SelectionKey.OP_ACCEPT);
    }

    public void start() {
        Thread loopThread = new Thread(this::eventLoop, "chord-nio-selector");
        loopThread.start();
    }

    private void eventLoop() {
        try {
            while (running) {
                selector.select();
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
    public void close() throws IOException {
        running = false;
        selector.wakeup();
        serverChannel.close();
        selector.close();
        workers.shutdownNow();
    }
}
