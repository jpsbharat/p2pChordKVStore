package com.p2p.chord;

import com.p2p.chord.net.*;
import com.p2p.chord.ring.NodeInfo;

import java.nio.charset.StandardCharsets;

public class Application {
    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9001;
        NodeInfo self = NodeInfo.of("127.0.0.1", port);

        try (NioServer server = new NioServer(port, req -> {
            String msg = new String(req.payload(), StandardCharsets.UTF_8);
            String reply = "Node " + self.id().value() + " ACK: " + msg;
            return new Frame(MessageType.RESPONSE, req.correlationId(), reply.getBytes(StandardCharsets.UTF_8));
        })) {
            server.start();
            System.out.println("Started Chord NIO node on port " + port + " with ID " + self.id().value());

            NioClient client = new NioClient();
            Frame resp = client.send("127.0.0.1", port, MessageType.PING, "hello".getBytes(StandardCharsets.UTF_8));
            System.out.println("Received: " + new String(resp.payload(), StandardCharsets.UTF_8));
        }
    }
}
