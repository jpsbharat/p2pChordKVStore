package com.p2p.chord.net;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.concurrent.atomic.AtomicLong;

public class NioClient {
    private static final AtomicLong ID_GEN = new AtomicLong(1);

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
            header.get();
            MessageType respType = MessageType.fromCode(header.get());
            long respCorrId = header.getLong();
            int len = header.getInt();

            ByteBuffer body = ByteBuffer.allocate(len);
            while (body.hasRemaining()) {
                if (channel.read(body) == -1) throw new IOException("Closed prematurely");
            }
            return new Frame(respType, respCorrId, body.array());
        }
    }
}
