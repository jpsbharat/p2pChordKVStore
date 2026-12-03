package com.p2p.chord.tools;

import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

/**
 * Deterministic key/value formats used by {@link LoadClient}, so that whoever checks the ring afterwards (a test, an
 * operator) can independently verify what every load client wrote.
 */
public final class WorkloadValues {
    private WorkloadValues() {
    }

    // --- Disjoint keys: every (client, thread, index) owns exactly one key ---

    public static String uniqueKey(int client, int thread, int index) {
        return "client-" + client + "/thread-" + thread + "/key-" + index;
    }

    public static String uniqueValue(int client, int thread, int index) {
        return "value-of[" + uniqueKey(client, thread, index) + "]";
    }

    // --- Versioned values: self-validating, so torn / interleaved / corrupted payloads are detectable ---

    /** A value written by {@code writer} as its {@code seq}-th write: {@code writer|seq|padding|crc32}. */
    public static String versioned(String writer, long seq, int paddingLength) {
        String body = writer + '|' + seq + '|' + String.valueOf(padChar(seq)).repeat(paddingLength);
        return body + '|' + crc(body);
    }

    public record Version(String writer, long seq) {
    }

    /** Parses and validates a {@link #versioned} value; throws if it is malformed in any way. */
    public static Version parseVersioned(String raw) {
        int crcSep = raw.lastIndexOf('|');
        if (crcSep < 0) throw new IllegalArgumentException("no checksum: " + abbreviate(raw));
        String body = raw.substring(0, crcSep);
        if (!raw.substring(crcSep + 1).equals(crc(body))) {
            throw new IllegalArgumentException("checksum mismatch: " + abbreviate(raw));
        }
        String[] parts = body.split("\\|", -1);
        if (parts.length != 3) throw new IllegalArgumentException("bad field count: " + abbreviate(raw));
        long seq = Long.parseLong(parts[1]);
        String padding = parts[2];
        for (int i = 0; i < padding.length(); i++) {
            if (padding.charAt(i) != padChar(seq)) {
                throw new IllegalArgumentException("corrupt padding: " + abbreviate(raw));
            }
        }
        return new Version(parts[0], seq);
    }

    public static String abbreviate(String s) {
        return s.length() <= 80 ? s : s.substring(0, 60) + "...(" + s.length() + " chars)";
    }

    private static char padChar(long seq) {
        return (char) ('a' + (seq % 26));
    }

    private static String crc(String s) {
        CRC32 crc = new CRC32();
        crc.update(s.getBytes(StandardCharsets.UTF_8));
        return Long.toHexString(crc.getValue());
    }
}
