package com.p2p.chord.net;

import java.nio.ByteBuffer;

public record Frame(MessageType type, long correlationId, byte[] payload) {
    public static final byte MAGIC = (byte) 0xC3;
    public static final int HEADER_SIZE = 14;

    public ByteBuffer encode() {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE + payload.length);
        buf.put(MAGIC);
        buf.put(type.code);
        buf.putLong(correlationId);
        buf.putInt(payload.length);
        buf.put(payload);
        buf.flip();
        return buf;
    }
}
