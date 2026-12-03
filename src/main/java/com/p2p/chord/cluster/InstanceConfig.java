package com.p2p.chord.cluster;

import com.p2p.chord.ring.NodeInfo;

/**
 * One Chord instance (node) of a cluster.
 *
 * @param id       logical instance name from the config file, e.g. {@code node1}
 * @param host     address the node advertises to its peers and whose hash is its ring id; must be reachable by the
 *                 other instances (the Chord listener itself binds to all interfaces)
 * @param port     Chord binary-protocol port
 * @param httpHost address the HTTP gateway binds to, or {@code null} if this instance has no HTTP gateway
 * @param httpPort HTTP gateway port ({@code 0} = none)
 */
public record InstanceConfig(String id, String host, int port, String httpHost, int httpPort) {

    public NodeInfo nodeInfo() {
        return NodeInfo.of(host, port);
    }

    public boolean hasHttp() {
        return httpHost != null && httpPort > 0;
    }

    public String address() {
        return host + ":" + port;
    }

    /** Base URL of the HTTP gateway, e.g. {@code http://127.0.0.1:8081}; {@code null} without a gateway. */
    public String httpBaseUrl() {
        if (!hasHttp()) return null;
        // A wildcard bind address is not something a browser can connect to; advertise the node's host instead.
        String h = ("0.0.0.0".equals(httpHost) || "::".equals(httpHost)) ? host : httpHost;
        if (h.contains(":")) h = "[" + h + "]"; // IPv6 literal
        return "http://" + h + ":" + httpPort;
    }
}
