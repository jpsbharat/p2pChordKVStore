package com.p2p.chord;

import com.p2p.chord.cluster.RingInspector;
import com.p2p.chord.net.Frame;
import com.p2p.chord.net.MessageType;
import com.p2p.chord.net.NioClient;
import com.p2p.chord.ring.NodeInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A configured address may point at something that is not a Chord node. Garbage responses must surface as
 * {@link IOException}s (a "node unreachable" condition), never as unchecked exceptions that kill the caller.
 */
@Timeout(30)
class NioClientTest {

    @Test
    void nonChordServerIsReportedAsIOException() throws Exception {
        try (FakeServer http = new FakeServer("HTTP/1.1 400 Bad Request\r\n\r\n".getBytes(StandardCharsets.US_ASCII))) {
            IOException e = assertThrows(IOException.class,
                    () -> new NioClient().send("127.0.0.1", http.port(), MessageType.PING, new byte[0]));
            assertTrue(e.getMessage().contains("not a Chord node"), e.getMessage());
        }
    }

    @Test
    void unknownMessageTypeIsReportedAsIOException() throws Exception {
        byte[] reply = ByteBuffer.allocate(Frame.HEADER_SIZE).put(Frame.MAGIC).put((byte) 99).putLong(1).putInt(0)
                .array();
        try (FakeServer server = new FakeServer(reply)) {
            IOException e = assertThrows(IOException.class,
                    () -> new NioClient().send("127.0.0.1", server.port(), MessageType.PING, new byte[0]));
            assertTrue(e.getMessage().contains("Invalid response"), e.getMessage());
        }
    }

    @Test
    void impossibleLengthIsReportedAsIOException() throws Exception {
        byte[] reply = ByteBuffer.allocate(Frame.HEADER_SIZE).put(Frame.MAGIC).put(MessageType.RESPONSE.code)
                .putLong(1).putInt(-1).array();
        try (FakeServer server = new FakeServer(reply)) {
            IOException e = assertThrows(IOException.class,
                    () -> new NioClient().send("127.0.0.1", server.port(), MessageType.PING, new byte[0]));
            assertTrue(e.getMessage().contains("Invalid response length"), e.getMessage());
        }
    }

    @Test
    void ringInspectorReportsNonChordEndpointAsUnreachable() throws Exception {
        try (FakeServer http = new FakeServer("HTTP/1.1 400 Bad Request\r\n\r\n".getBytes(StandardCharsets.US_ASCII))) {
            RingInspector.Status status = new RingInspector(List.of(NodeInfo.of("127.0.0.1", http.port()))).inspect();
            assertFalse(status.stable());
            assertTrue(status.description().contains("unreachable"), status.description());
        }
    }

    /** Answers every connection with a fixed byte sequence after reading a request header. */
    private static final class FakeServer implements AutoCloseable {
        private final ServerSocket socket = new ServerSocket(0);

        FakeServer(byte[] reply) throws IOException {
            Thread acceptor = new Thread(() -> {
                while (!socket.isClosed()) {
                    try (Socket s = socket.accept()) {
                        s.getInputStream().readNBytes(Frame.HEADER_SIZE);
                        s.getOutputStream().write(reply);
                        s.getOutputStream().flush();
                    } catch (IOException ignored) {
                        // closed or client went away
                    }
                }
            }, "fake-server");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return socket.getLocalPort();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
