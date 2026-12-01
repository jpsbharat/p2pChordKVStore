package com.p2p.chord.net;

public enum MessageType {
    PING((byte) 1),
    FIND_SUCCESSOR((byte) 2),
    GET_PREDECESSOR((byte) 3),
    NOTIFY((byte) 4),
    PUT((byte) 5),
    GET((byte) 6),
    RESPONSE((byte) 7);

    public final byte code;

    MessageType(byte code) {
        this.code = code;
    }

    public static MessageType fromCode(byte code) {
        for (MessageType t : values()) {
            if (t.code == code) return t;
        }
        throw new IllegalArgumentException("Unknown message code: " + code);
    }
}
