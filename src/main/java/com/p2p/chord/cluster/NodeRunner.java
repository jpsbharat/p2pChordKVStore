package com.p2p.chord.cluster;

import com.p2p.chord.client.ChordClient;
import com.p2p.chord.http.HttpGateway;
import com.p2p.chord.ring.ChordNode;
import com.p2p.chord.ring.NodeInfo;

import java.io.IOException;
import java.net.BindException;
import java.time.Duration;

/**
 * Runs one Chord instance in the current JVM: the {@link ChordNode} plus, if configured, its {@link HttpGateway}.
 * A non-seed instance waits (up to the join timeout) for its bootstrap node to answer before joining, so instances
 * may be started in any order or in parallel.
 */
public final class NodeRunner implements AutoCloseable {
    private final InstanceConfig instance;
    private final ChordNode node;
    private final HttpGateway gateway;

    private NodeRunner(InstanceConfig instance, ChordNode node, HttpGateway gateway) {
        this.instance = instance;
        this.node = node;
        this.gateway = gateway;
    }

    /**
     * @param instance  the instance to run
     * @param bootstrap the node to join through, or {@code null} to start a new ring (seed)
     */
    public static NodeRunner start(InstanceConfig instance, NodeInfo bootstrap, Duration joinTimeout)
            throws IOException, InterruptedException {
        NodeInfo self = instance.nodeInfo();
        boolean seed = bootstrap == null || bootstrap.equals(self);
        if (!seed) awaitReachable(bootstrap, joinTimeout);

        ChordNode node;
        try {
            node = new ChordNode(instance.host(), instance.port());
        } catch (BindException e) {
            throw new IOException("Cannot listen on Chord port " + instance.port() + " of instance " + instance.id()
                    + ": " + e.getMessage(), e);
        }
        HttpGateway gateway = null;
        try {
            node.start(seed ? null : bootstrap);
            if (instance.hasHttp()) {
                try {
                    gateway = HttpGateway.start(node, instance.httpHost(), instance.httpPort());
                } catch (BindException e) {
                    throw new IOException("Cannot listen on HTTP address " + instance.httpHost() + ":"
                            + instance.httpPort() + " of instance " + instance.id() + ": " + e.getMessage(), e);
                }
            }
            return new NodeRunner(instance, node, gateway);
        } catch (IOException | RuntimeException e) {
            if (gateway != null) gateway.close();
            node.close();
            throw e;
        }
    }

    private static void awaitReachable(NodeInfo bootstrap, Duration timeout) throws IOException, InterruptedException {
        ChordClient client = new ChordClient();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!client.ping(bootstrap)) {
            if (System.nanoTime() > deadline) {
                throw new IOException("Bootstrap node " + bootstrap.host() + ":" + bootstrap.port()
                        + " did not answer within " + timeout.toSeconds() + "s");
            }
            Thread.sleep(250);
        }
    }

    public InstanceConfig instance() {
        return instance;
    }

    public ChordNode node() {
        return node;
    }

    /** The HTTP gateway's port, or {@code 0} if this instance has none. */
    public int httpPort() {
        return gateway == null ? 0 : gateway.port();
    }

    @Override
    public void close() throws IOException {
        if (gateway != null) gateway.close();
        node.close();
    }
}
