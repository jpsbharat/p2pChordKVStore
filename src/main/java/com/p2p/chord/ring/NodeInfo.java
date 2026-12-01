package com.p2p.chord.ring;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public record NodeInfo(ChordId id, String host, int port) {
    public static NodeInfo of(String host, int port) {
        return new NodeInfo(ChordId.hash(host + ":" + port), host, port);
    }

    public byte[] toBytes() {
        byte[] hostBytes = host.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(8 + 4 + hostBytes.length + 4);
        buf.putLong(id.value());
        buf.putInt(hostBytes.length);
        buf.put(hostBytes);
        buf.putInt(port);
        return buf.array();
    }

    public static NodeInfo fromBytes(byte[] data) {
        if (data == null || data.length == 0) return null;
        ByteBuffer buf = ByteBuffer.wrap(data);
        long idVal = buf.getLong();
        int hostLen = buf.getInt();
        byte[] hostBytes = new byte[hostLen];
        buf.get(hostBytes);
        int port = buf.getInt();
        return new NodeInfo(new ChordId(idVal), new String(hostBytes, StandardCharsets.UTF_8), port);
    }
}
