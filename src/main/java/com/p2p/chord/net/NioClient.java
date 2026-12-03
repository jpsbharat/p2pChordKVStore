package com.p2p.chord.net;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.concurrent.atomic.AtomicLong;

public class NioClient {
    private static final AtomicLong ID_GEN = new AtomicLong(1);
    /** Upper bound for a response payload; nodes never send more than their 64 KiB request buffer can carry. */
    private static final int MAX_RESPONSE_BYTES = 16 * 1024 * 1024;

    public Frame send(String host, int port, MessageType type, byte[] payload) throws IOException {
        long corrId = ID_GEN.getAndIncrement();
        Frame req = new Frame(type, corrId, payload);

        try (SocketChannel channel = SocketChannel.open(new InetSocketAddress(host, port))) {
            ByteBuffer out = req.encode();
            while (out.hasRemaining()) channel.write(out);

            ByteBuffer header = ByteBuffer.allocate(Frame.HEADER_SIZE);
            while (header.hasRemaining()) {
                if (channel.read(header) == -1) throw new IOException("Closed prematurely");
            }
            header.flip();
            // Whatever listens on host:port may not be a Chord node (wrong address, another service): reject garbage
            // as an IOException instead of letting an unchecked exception or a huge allocation escape to the caller.
            if (header.get() != Frame.MAGIC) {
                throw new IOException("Unexpected response from " + host + ":" + port + " (not a Chord node?)");
            }
            MessageType respType;
            try {
                respType = MessageType.fromCode(header.get());
            } catch (IllegalArgumentException e) {
                throw new IOException("Invalid response from " + host + ":" + port + ": " + e.getMessage());
            }
            long respCorrId = header.getLong();
            int len = header.getInt();
            if (len < 0 || len > MAX_RESPONSE_BYTES) {
                throw new IOException("Invalid response length " + len + " from " + host + ":" + port);
            }

            ByteBuffer body = ByteBuffer.allocate(len);
            while (body.hasRemaining()) {
                if (channel.read(body) == -1) throw new IOException("Closed prematurely");
            }
            return new Frame(respType, respCorrId, body.array());
        }
    }
}
