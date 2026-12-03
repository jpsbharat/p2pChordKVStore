package com.p2p.chord.client;

import com.p2p.chord.net.Frame;
import com.p2p.chord.net.MessageType;
import com.p2p.chord.net.NioClient;
import com.p2p.chord.ring.ChordId;
import com.p2p.chord.ring.NodeInfo;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * An <em>external</em> client of a Chord ring: it is not a ring member and owns no keys. It speaks the node wire
 * protocol directly and routes exactly like {@code ChordNode.put/get}: any entry node resolves the owner of a key via
 * {@code FIND_SUCCESSOR}, then {@code PUT}/{@code GET} go straight to that owner.
 *
 * <p>Thread-safe; every call opens its own connection.
 */
public final class ChordClient {
    private final NioClient nio = new NioClient();

    /** {@code true} if the node answers a PING. */
    public boolean ping(NodeInfo node) {
        try {
            Frame resp = nio.send(node.host(), node.port(), MessageType.PING, new byte[0]);
            return Arrays.equals(resp.payload(), new byte[]{1});
        } catch (IOException e) {
            return false;
        }
    }

    /** Asks {@code entry} which node owns {@code id}. */
    public NodeInfo findSuccessor(NodeInfo entry, ChordId id) throws IOException {
        byte[] payload = ByteBuffer.allocate(8).putLong(id.value()).array();
        Frame resp = nio.send(entry.host(), entry.port(), MessageType.FIND_SUCCESSOR, payload);
        NodeInfo result = NodeInfo.fromBytes(resp.payload());
        if (result == null) {
            throw new IOException("FIND_SUCCESSOR(" + id.value() + ") failed at " + entry);
        }
        return result;
    }

    /** The node's immediate successor, i.e. the owner of {@code id + 1}. */
    public NodeInfo successorOf(NodeInfo node) throws IOException {
        return findSuccessor(node, new ChordId((node.id().value() + 1) % ChordId.RING_SIZE));
    }

    /** The node's current predecessor pointer, or {@code null} if it has none yet. */
    public NodeInfo predecessorOf(NodeInfo node) throws IOException {
        Frame resp = nio.send(node.host(), node.port(), MessageType.GET_PREDECESSOR, new byte[0]);
        return NodeInfo.fromBytes(resp.payload());
    }

    public NodeInfo ownerOf(NodeInfo entry, String key) throws IOException {
        return findSuccessor(entry, ChordId.hash(key));
    }

    /** Stores {@code value} under {@code key}, routing through {@code entry}. Returns the node that stored it. */
    public NodeInfo put(NodeInfo entry, String key, byte[] value) throws IOException {
        NodeInfo owner = ownerOf(entry, key);
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(4 + keyBytes.length + value.length);
        buf.putInt(keyBytes.length).put(keyBytes).put(value);
        Frame resp = nio.send(owner.host(), owner.port(), MessageType.PUT, buf.array());
        if (!Arrays.equals(resp.payload(), new byte[]{1})) {
            throw new IOException("PUT '" + key + "' was not acknowledged by " + owner);
        }
        return owner;
    }

    public NodeInfo put(NodeInfo entry, String key, String value) throws IOException {
        return put(entry, key, value.getBytes(StandardCharsets.UTF_8));
    }

    /** Reads {@code key}, routing through {@code entry}; {@code null} if absent (the protocol encodes "absent" as empty). */
    public byte[] get(NodeInfo entry, String key) throws IOException {
        return getDirect(ownerOf(entry, key), key);
    }

    public String getString(NodeInfo entry, String key) throws IOException {
        return toString(get(entry, key));
    }

    /** Reads {@code key} from {@code node}'s local storage, bypassing routing; {@code null} if it holds no such key. */
    public byte[] getDirect(NodeInfo node, String key) throws IOException {
        Frame resp = nio.send(node.host(), node.port(), MessageType.GET, key.getBytes(StandardCharsets.UTF_8));
        return resp.payload().length == 0 ? null : resp.payload();
    }

    public String getDirectString(NodeInfo node, String key) throws IOException {
        return toString(getDirect(node, key));
    }

    private static String toString(byte[] value) {
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }
}
