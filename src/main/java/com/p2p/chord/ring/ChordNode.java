package com.p2p.chord.ring;

import com.p2p.chord.net.Frame;
import com.p2p.chord.net.MessageType;
import com.p2p.chord.net.NioClient;
import com.p2p.chord.net.NioServer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ChordNode implements AutoCloseable {
    private final NodeInfo self;
    private final NioServer server;
    private final NioClient client = new NioClient();
    private final ConcurrentHashMap<String, byte[]> storage = new ConcurrentHashMap<>();

    private volatile NodeInfo predecessor;
    private volatile NodeInfo successor;
    private final NodeInfo[] fingerTable = new NodeInfo[ChordId.M_BITS];
    private final AtomicInteger nextFinger = new AtomicInteger(0);

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(3);

    public ChordNode(String host, int port) throws IOException {
        this.self = NodeInfo.of(host, port);
        this.successor = self; // Initially points to itself
        for (int i = 0; i < ChordId.M_BITS; i++) {
            fingerTable[i] = self;
        }
        this.server = new NioServer(port, this::handleFrame);
    }

    public void start(NodeInfo bootstrapPeer) throws IOException {
        server.start();
        if (bootstrapPeer != null && !bootstrapPeer.equals(self)) {
            this.successor = rpcFindSuccessor(bootstrapPeer, self.id());
        }
        scheduler.scheduleAtFixedRate(this::stabilize, 500, 1000, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::fixFingers, 500, 500, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::checkPredecessor, 1000, 2000, TimeUnit.MILLISECONDS);
    }

    // --- Core Chord Routing ---

    public NodeInfo findSuccessor(ChordId id) throws IOException {
        NodeInfo succ = this.successor;
        if (id.isInHalfOpen(self.id(), succ.id())) {
            return succ;
        }
        NodeInfo closest = closestPrecedingNode(id);
        if (closest.equals(self)) {
            return succ;
        }
        return rpcFindSuccessor(closest, id);
    }

    private NodeInfo closestPrecedingNode(ChordId id) {
        for (int i = ChordId.M_BITS - 1; i >= 0; i--) {
            NodeInfo finger = fingerTable[i];
            if (finger != null && !finger.equals(self) && isStrictlyBetween(finger.id(), self.id(), id)) {
                return finger;
            }
        }
        // Fingers are filled lazily by fixFingers() (one entry per tick), so shortly after a join they may all still
        // point at this node. The successor is always a valid hop (it is finger[1] in the Chord paper); without this,
        // findSuccessor() would answer "my successor" even for ids lying far beyond it.
        NodeInfo succ = this.successor;
        if (!succ.equals(self) && isStrictlyBetween(succ.id(), self.id(), id)) {
            return succ;
        }
        return self;
    }

    private boolean isStrictlyBetween(ChordId target, ChordId start, ChordId end) {
        return !target.equals(end) && target.isInHalfOpen(start, end);
    }

    // --- Key-Value API ---

    public void put(String key, byte[] value) throws IOException {
        ChordId keyId = ChordId.hash(key);
        NodeInfo owner = findSuccessor(keyId);
        if (owner.equals(self)) {
            storage.put(key, value);
        } else {
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.allocate(4 + keyBytes.length + value.length);
            buf.putInt(keyBytes.length);
            buf.put(keyBytes);
            buf.put(value);
            client.send(owner.host(), owner.port(), MessageType.PUT, buf.array());
        }
    }

    public byte[] get(String key) throws IOException {
        ChordId keyId = ChordId.hash(key);
        NodeInfo owner = findSuccessor(keyId);
        if (owner.equals(self)) {
            return storage.get(key);
        } else {
            Frame resp = client.send(owner.host(), owner.port(), MessageType.GET, key.getBytes(StandardCharsets.UTF_8));
            return resp.payload().length == 0 ? null : resp.payload();
        }
    }

    // --- Stabilization Background Tasks ---

    private void stabilize() {
        try {
            NodeInfo succ = this.successor;
            // x = successor.predecessor. A node that is its own successor (the seed before it has learned of any
            // peer) must consult its *own* predecessor, otherwise it can never adopt a successor and the ring
            // never closes.
            NodeInfo x = succ.equals(self) ? this.predecessor : rpcGetPredecessor(succ);
            if (x != null && !x.equals(self) && isStrictlyBetween(x.id(), self.id(), succ.id())) {
                this.successor = x;
                succ = x;
            }
            if (succ.equals(self)) return; // still alone in the ring
            client.send(succ.host(), succ.port(), MessageType.NOTIFY, self.toBytes());
        } catch (Exception ignored) {
            // Peer temporarily unreachable; retry on next tick
        }
    }

    private void notifyPeer(NodeInfo candidate) {
        NodeInfo pred = this.predecessor;
        if (pred == null || isStrictlyBetween(candidate.id(), pred.id(), self.id())) {
            this.predecessor = candidate;
        }
    }

    private void fixFingers() {
        try {
            int idx = nextFinger.getAndUpdate(i -> (i + 1) % ChordId.M_BITS);
            ChordId target = self.id().addPowerOfTwo(idx);
            fingerTable[idx] = findSuccessor(target);
        } catch (Exception ignored) {
        }
    }

    private void checkPredecessor() {
        NodeInfo pred = this.predecessor;
        if (pred == null) return;
        try {
            client.send(pred.host(), pred.port(), MessageType.PING, new byte[0]);
        } catch (IOException e) {
            this.predecessor = null;
        }
    }

    // --- RPC Helpers & Server Handler ---

    private NodeInfo rpcFindSuccessor(NodeInfo target, ChordId id) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(8).putLong(id.value());
        Frame resp = client.send(target.host(), target.port(), MessageType.FIND_SUCCESSOR, buf.array());
        return NodeInfo.fromBytes(resp.payload());
    }

    private NodeInfo rpcGetPredecessor(NodeInfo target) throws IOException {
        Frame resp = client.send(target.host(), target.port(), MessageType.GET_PREDECESSOR, new byte[0]);
        return NodeInfo.fromBytes(resp.payload());
    }

    private Frame handleFrame(Frame req) {
        try {
            switch (req.type()) {
                case PING -> {
                    return new Frame(MessageType.RESPONSE, req.correlationId(), new byte[]{1});
                }
                case FIND_SUCCESSOR -> {
                    long targetId = ByteBuffer.wrap(req.payload()).getLong();
                    NodeInfo result = findSuccessor(new ChordId(targetId));
                    return new Frame(MessageType.RESPONSE, req.correlationId(), result.toBytes());
                }
                case GET_PREDECESSOR -> {
                    NodeInfo pred = this.predecessor;
                    byte[] out = (pred == null) ? new byte[0] : pred.toBytes();
                    return new Frame(MessageType.RESPONSE, req.correlationId(), out);
                }
                case NOTIFY -> {
                    NodeInfo candidate = NodeInfo.fromBytes(req.payload());
                    if (candidate != null) notifyPeer(candidate);
                    return new Frame(MessageType.RESPONSE, req.correlationId(), new byte[0]);
                }
                case PUT -> {
                    ByteBuffer buf = ByteBuffer.wrap(req.payload());
                    int keyLen = buf.getInt();
                    byte[] keyBytes = new byte[keyLen];
                    buf.get(keyBytes);
                    byte[] valBytes = new byte[buf.remaining()];
                    buf.get(valBytes);
                    storage.put(new String(keyBytes, StandardCharsets.UTF_8), valBytes);
                    return new Frame(MessageType.RESPONSE, req.correlationId(), new byte[]{1});
                }
                case GET -> {
                    String key = new String(req.payload(), StandardCharsets.UTF_8);
                    byte[] val = storage.getOrDefault(key, new byte[0]);
                    return new Frame(MessageType.RESPONSE, req.correlationId(), val);
                }
                default -> {
                    return new Frame(MessageType.RESPONSE, req.correlationId(), new byte[0]);
                }
            }
        } catch (Exception e) {
            return new Frame(MessageType.RESPONSE, req.correlationId(), new byte[0]);
        }
    }

    public NodeInfo getSelf() {
        return self;
    }

    public NodeInfo getSuccessor() {
        return successor;
    }

    public NodeInfo getPredecessor() {
        return predecessor;
    }

    @Override
    public void close() throws IOException {
        scheduler.shutdownNow();
        server.close();
    }
}

