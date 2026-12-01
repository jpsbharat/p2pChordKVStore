package com.p2p.chord.net;

public enum MessageType {
    PING((byte) 1), FIND_SUCCESSOR((byte) 2), NOTIFY((byte) 3),
    PUT((byte) 4), GET((byte) 5), RESPONSE((byte) 6);

    public final byte code;

    MessageType(byte code) { this.code = code; }

    public static MessageType fromCode(byte code) {
        for (MessageType type : values()) if (type.code == code) return type;
        throw new IllegalArgumentException("Unknown message type: " + code);
    }
}
