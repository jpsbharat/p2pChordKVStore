package com.p2p.chord;

import com.p2p.chord.ring.ChordNode;

import java.nio.charset.StandardCharsets;

public class Application {
    public static void main(String[] args) throws Exception {
        String podMode = System.getenv("CHORD_POD_MODE");
        if (!"true".equalsIgnoreCase(podMode)) {
            runLocalCluster();
            return;
        }

        String host = System.getenv().getOrDefault("CHORD_HOST", "0.0.0.0");
        int port = Integer.parseInt(System.getenv().getOrDefault("CHORD_PORT", "9001"));
        String bootstrapHost = System.getenv("CHORD_BOOTSTRAP_HOST");

        try (ChordNode node = new ChordNode(host, port)) {
            if (bootstrapHost == null || bootstrapHost.isBlank()) {
                node.start(null);
                System.out.println("Chord seed node listening on " + host + ':' + port);
            } else {
                int bootstrapPort = Integer.parseInt(System.getenv().getOrDefault("CHORD_BOOTSTRAP_PORT", "9001"));
                node.start(com.p2p.chord.ring.NodeInfo.of(bootstrapHost, bootstrapPort));
                System.out.println("Chord node listening on " + host + ':' + port
                        + "; bootstrapped via " + bootstrapHost + ':' + bootstrapPort);
            }

            Thread.sleep(Long.MAX_VALUE);
        }
    }

    private static void runLocalCluster() throws Exception {
        try (ChordNode node1 = new ChordNode("127.0.0.1", 9001);
             ChordNode node2 = new ChordNode("127.0.0.1", 9002);
             ChordNode node3 = new ChordNode("127.0.0.1", 9003)) {

            node1.start(null);
            node2.start(node1.getSelf());
            node3.start(node1.getSelf());

            Thread.sleep(2500);
            node1.put("user:01", "jpsbharat".getBytes(StandardCharsets.UTF_8));
            byte[] result = node3.get("user:01");

            System.out.println("Fetched from Node 3: " + new String(result, StandardCharsets.UTF_8));
        }
    }
}
