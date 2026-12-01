package com.p2p.chord;

import com.p2p.chord.ring.ChordNode;

import java.nio.charset.StandardCharsets;

public class Application {
    public static void main(String[] args) throws Exception {
        try (ChordNode node1 = new ChordNode("127.0.0.1", 9001);
             ChordNode node2 = new ChordNode("127.0.0.1", 9002);
             ChordNode node3 = new ChordNode("127.0.0.1", 9003)) {

            node1.start(null); // Seed node
            node2.start(node1.getSelf());
            node3.start(node1.getSelf());

            // Wait briefly for stabilization rounds to converge the ring
            Thread.sleep(2500);

            // Write via node 1, read via node 3
            node1.put("user:01", "jpsbharat".getBytes(StandardCharsets.UTF_8));
            byte[] result = node3.get("user:01");

            System.out.println("Fetched from Node 3: " + new String(result, StandardCharsets.UTF_8));
        }
    }
}
