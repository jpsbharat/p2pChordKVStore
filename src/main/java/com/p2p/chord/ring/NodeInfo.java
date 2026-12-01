package com.p2p.chord.ring;

public record NodeInfo(ChordId id, String host, int port) {
    public static NodeInfo of(String host, int port) {
        return new NodeInfo(ChordId.hash(host + ":" + port), host, port);
    }
}
