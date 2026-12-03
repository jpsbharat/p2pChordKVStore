package com.p2p.chord;

import com.p2p.chord.net.Frame;
import com.p2p.chord.net.MessageType;
import com.p2p.chord.net.NioServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Regression tests for {@link NioServer#close()}: closing used to close the selector from the caller's thread while
 * the {@code chord-nio-selector} thread was still using it, killing that thread with a
 * {@link java.nio.channels.ClosedSelectorException}.
 */
@Timeout(60)
class NioServerShutdownTest {
    private static final String SELECTOR_THREAD = "chord-nio-selector";

    private final List<Throwable> uncaught = new CopyOnWriteArrayList<>();
    private Thread.UncaughtExceptionHandler previousHandler;

    @BeforeEach
    void captureUncaughtExceptions() {
        previousHandler = Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((thread, error) -> uncaught.add(error));
    }

    @AfterEach
    void restoreHandler() {
        Thread.setDefaultUncaughtExceptionHandler(previousHandler);
    }

    @Test
    void closeNeverCrashesTheSelectorThread() throws Exception {
        for (int i = 0; i < 50; i++) {
            int port = freePort();
            NioServer server = new NioServer(port, NioServerShutdownTest::pong);
            server.start();
            if (i % 2 == 0) {
                assertArrayEquals(new byte[]{1}, roundTrip(port), "server should answer before it is closed");
            }
            server.close();
        }
        awaitNoSelectorThreads();
        assertEquals(List.of(), uncaught, "selector threads must terminate without uncaught exceptions");
    }

    @Test
    void closeStopsTheSelectorThreadAndReleasesListenerAndConnections() throws Exception {
        int port = freePort();
        NioServer server = new NioServer(port, NioServerShutdownTest::pong);
        server.start();

        try (Socket connection = new Socket("127.0.0.1", port)) {
            connection.setSoTimeout(5_000);
            writePing(connection);
            assertEquals(Frame.HEADER_SIZE + 1, connection.getInputStream().readNBytes(Frame.HEADER_SIZE + 1).length);

            server.close();

            assertTrue(selectorThreads().isEmpty(), "close() must return only after the selector thread exited");
            try {
                assertEquals(-1, connection.getInputStream().read(), "accepted connections must be closed");
            } catch (SocketTimeoutException e) {
                fail("accepted connection was left open after close()");
            }
        }
        assertPortIsFree(port);
        assertEquals(List.of(), uncaught);
    }

    @Test
    void closeIsIdempotentAndWorksWithoutStart() throws Exception {
        int port = freePort();
        NioServer neverStarted = new NioServer(port, NioServerShutdownTest::pong);
        neverStarted.close();
        neverStarted.close();
        assertPortIsFree(port);
        assertThrows(IllegalStateException.class, neverStarted::start);

        NioServer started = new NioServer(port, NioServerShutdownTest::pong);
        started.start();
        started.close();
        started.close();
        assertPortIsFree(port);
        assertEquals(List.of(), uncaught);
    }

    // --- helpers ---

    private static Frame pong(Frame request) {
        return new Frame(MessageType.RESPONSE, request.correlationId(), new byte[]{1});
    }

    private static byte[] roundTrip(int port) throws IOException {
        try (Socket s = new Socket("127.0.0.1", port)) {
            s.setSoTimeout(5_000);
            writePing(s);
            InputStream in = s.getInputStream();
            ByteBuffer header = ByteBuffer.wrap(in.readNBytes(Frame.HEADER_SIZE));
            header.position(10);
            return in.readNBytes(header.getInt());
        }
    }

    private static void writePing(Socket s) throws IOException {
        ByteBuffer frame = new Frame(MessageType.PING, 1, new byte[0]).encode();
        s.getOutputStream().write(frame.array(), 0, frame.limit());
        s.getOutputStream().flush();
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static void assertPortIsFree(int port) throws IOException {
        try (ServerSocket s = new ServerSocket()) {
            s.setReuseAddress(true);
            s.bind(new InetSocketAddress(port)); // throws BindException if the listener was leaked
        }
    }

    private static List<Thread> selectorThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().equals(SELECTOR_THREAD) && t.isAlive())
                .toList();
    }

    private static void awaitNoSelectorThreads() throws InterruptedException {
        for (Thread t : selectorThreads()) {
            t.join(5_000);
        }
        assertEquals(List.of(), selectorThreads(), "selector threads still running");
    }
}
