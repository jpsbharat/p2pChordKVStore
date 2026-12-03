package com.p2p.chord.cluster;

import com.p2p.chord.client.ChordClient;
import com.p2p.chord.ring.NodeInfo;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

/** Checks, from the outside, whether a set of nodes forms a correct Chord ring. */
public final class RingInspector {
    private final ChordClient client = new ChordClient();
    private final List<NodeInfo> ring;

    public RingInspector(Collection<NodeInfo> nodes) {
        this.ring = nodes.stream().sorted(Comparator.comparingLong(n -> n.id().value())).toList();
    }

    /** The nodes ordered by ring id. */
    public List<NodeInfo> ringOrder() {
        return ring;
    }

    /** The node that must own {@code keyId}: the first node clockwise whose id is {@code >= keyId}. */
    public NodeInfo expectedOwner(long keyId) {
        return ring.stream().filter(n -> n.id().value() >= keyId).findFirst().orElse(ring.get(0));
    }

    /** Result of one inspection: whether the ring is correct, plus a per-node description. */
    public record Status(boolean stable, String description) {
    }

    /** Ring is correct when every node's successor and predecessor pointers reference its true neighbours. */
    public Status inspect() {
        boolean stable = true;
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < ring.size(); i++) {
            NodeInfo node = ring.get(i);
            NodeInfo expectedPred = ring.get(Math.floorMod(i - 1, ring.size()));
            NodeInfo expectedSucc = ring.get((i + 1) % ring.size());
            try {
                NodeInfo pred = client.predecessorOf(node);
                NodeInfo succ = client.successorOf(node);
                boolean ok = expectedSucc.equals(succ) && (ring.size() == 1 ? pred == null || pred.equals(node)
                        : expectedPred.equals(pred));
                stable &= ok;
                sb.append(String.format("%n  %-22s pred=%-22s succ=%-22s %s", describe(node), describe(pred),
                        describe(succ), ok ? "ok" : "(want pred=" + describe(expectedPred) + " succ="
                                + describe(expectedSucc) + ")"));
            } catch (IOException | RuntimeException e) { // an inspection problem must never kill the caller
                stable = false;
                sb.append(String.format("%n  %-22s unreachable (%s)", describe(node), e.getMessage()));
            }
        }
        return new Status(stable, sb.toString());
    }

    /** Polls until the ring is correct or {@code timeout} expires; returns the last status. */
    public Status awaitStable(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Status status = inspect();
        while (!status.stable() && System.nanoTime() < deadline) {
            Thread.sleep(200);
            status = inspect();
        }
        return status;
    }

    public static String describe(NodeInfo n) {
        return n == null ? "-" : n.host() + ":" + n.port();
    }
}
