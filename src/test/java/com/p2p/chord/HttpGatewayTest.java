package com.p2p.chord;

import com.p2p.chord.client.ChordClient;
import com.p2p.chord.cluster.RingInspector;
import com.p2p.chord.http.HttpGateway;
import com.p2p.chord.ring.ChordId;
import com.p2p.chord.ring.ChordNode;
import com.p2p.chord.ring.NodeInfo;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The HTTP URL of every node ({@code /kv/{key}}) against an in-process 3-node ring. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(60)
class HttpGatewayTest {
    private final List<ChordNode> nodes = new ArrayList<>();
    private final List<HttpGateway> gateways = new ArrayList<>();
    private RingInspector ring;

    @BeforeAll
    void startRingWithGateways() throws Exception {
        for (int port : freePorts(3)) {
            ChordNode node = new ChordNode("127.0.0.1", port);
            node.start(nodes.isEmpty() ? null : nodes.get(0).getSelf());
            nodes.add(node);
        }
        ring = new RingInspector(nodes.stream().map(ChordNode::getSelf).toList());
        RingInspector.Status status = ring.awaitStable(Duration.ofSeconds(30));
        assertTrue(status.stable(), "ring did not stabilize:" + status.description());
        for (ChordNode node : nodes) gateways.add(HttpGateway.start(node, "127.0.0.1", 0));
    }

    @AfterAll
    void stop() throws IOException {
        for (HttpGateway g : gateways) g.close();
        for (ChordNode n : nodes) n.close();
    }

    @Test
    void valueWrittenThroughOneUrlIsReturnedByEveryNodesUrl() throws Exception {
        assertEquals(204, request("PUT", 0, "user:01", "jpsbharat").status());
        for (int g = 0; g < gateways.size(); g++) {
            Response r = request("GET", g, "user:01", null);
            assertEquals(200, r.status(), "GET via gateway " + g);
            assertEquals("jpsbharat", r.body(), "GET via gateway " + g);
            assertEquals("text/plain; charset=UTF-8", r.contentType());
        }
    }

    @Test
    void valueIsStoredInTheRingOnTheOwningNode() throws Exception {
        String key = "stored-on-owner";
        assertEquals(204, request("PUT", 2, key, "v1").status());
        NodeInfo owner = ring.expectedOwner(ChordId.hash(key).value());
        assertEquals("v1", new ChordClient().getDirectString(owner, key), "value must live on the key's owner");
    }

    @ParameterizedTest
    @ValueSource(strings = {"user:01", "with space", "a/b/c", "unicode-ключ-鍵", "100%", "q?x=1&y=2", "hash#tag"})
    void keysWithSpecialCharactersRoundTrip(String key) throws Exception {
        String value = "value of " + key + " \u2713\nsecond line";
        assertEquals(204, request("PUT", 1, key, value).status());
        Response r = request("GET", 2, key, null);
        assertEquals(200, r.status());
        assertEquals(value, r.body());
    }

    @Test
    void postAlsoStoresAndLaterWritesOverwrite() throws Exception {
        assertEquals(204, request("POST", 0, "overwrite", "first").status());
        assertEquals(204, request("PUT", 1, "overwrite", "second").status());
        assertEquals("second", request("GET", 2, "overwrite", null).body());
    }

    @Test
    void missingKeyIs404() throws Exception {
        Response r = request("GET", 1, "never-written", null);
        assertEquals(404, r.status());
        assertTrue(r.body().contains("never-written"), r.body());
    }

    @Test
    void invalidRequestsAreRejected() throws Exception {
        assertEquals(400, raw("GET", 0, "/kv/", null).status(), "empty key");
        assertEquals(400, request("PUT", 0, "empty-value", "").status(), "empty value");
        assertEquals(413, request("PUT", 0, "too-big", "x".repeat(HttpGateway.MAX_VALUE_BYTES + 1)).status());
        Response delete = request("DELETE", 0, "user:01", null);
        assertEquals(405, delete.status());
        assertEquals("GET, PUT, POST", delete.allow());
        assertEquals(404, raw("GET", 0, "/nothing-here", null).status());
    }

    @Test
    void largestAllowedValueRoundTrips() throws Exception {
        String big = "y".repeat(HttpGateway.MAX_VALUE_BYTES);
        assertEquals(204, request("PUT", 0, "big", big).status());
        assertEquals(big, request("GET", 1, "big", null).body());
    }

    @Test
    void healthReportsTheNodeAndItsNeighbours() throws Exception {
        Response r = raw("GET", 1, "/health", null);
        assertEquals(200, r.status());
        NodeInfo self = nodes.get(1).getSelf();
        assertTrue(r.body().contains("\"status\":\"UP\""), r.body());
        assertTrue(r.body().contains("\"address\":\"127.0.0.1:" + self.port() + "\""), r.body());
        assertTrue(r.body().contains("\"successor\":{"), r.body());
    }

    @Test
    void concurrentHttpClientsThroughDifferentNodes() throws Exception {
        int threads = 8, opsPerThread = 25;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int thread = t;
                tasks.add(() -> {
                    for (int i = 0; i < opsPerThread; i++) {
                        String key = "http-t" + thread + "-k" + i;
                        String value = "v-" + thread + "-" + i;
                        assertEquals(204, request("PUT", (thread + i) % 3, key, value).status(), key);
                        Response r = request("GET", (thread + i + 1) % 3, key, null);
                        assertEquals(200, r.status(), key);
                        assertEquals(value, r.body(), key);
                    }
                    return null;
                });
            }
            for (Future<Void> f : pool.invokeAll(tasks)) f.get(); // rethrows the first failed assertion
        } finally {
            pool.shutdownNow();
        }
    }

    // --- HTTP helpers (HttpURLConnection keeps the test free of extra modules) ---

    private record Response(int status, String body, String contentType, String allow) {
    }

    private Response request(String method, int gateway, String key, String body) throws IOException {
        try {
            URI uri = new URI("http", null, "127.0.0.1", gateways.get(gateway).port(), "/kv/" + key, null, null);
            return send(method, uri.toASCIIString(), body);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(e);
        }
    }

    private Response raw(String method, int gateway, String path, String body) throws IOException {
        return send(method, "http://127.0.0.1:" + gateways.get(gateway).port() + path, body);
    }

    private static Response send(String method, String url, String body) throws IOException {
        HttpURLConnection c = (HttpURLConnection) URI.create(url).toURL().openConnection();
        c.setRequestMethod(method);
        c.setConnectTimeout(5_000);
        c.setReadTimeout(15_000);
        if (body != null) {
            c.setDoOutput(true);
            try (OutputStream out = c.getOutputStream()) {
                out.write(body.getBytes(StandardCharsets.UTF_8));
            }
        }
        int status = c.getResponseCode();
        InputStream in = status >= 400 ? c.getErrorStream() : c.getInputStream();
        String text = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, text, c.getContentType(), c.getHeaderField("Allow"));
    }

    private static List<Integer> freePorts(int count) throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) sockets.add(new ServerSocket(0));
            return sockets.stream().map(ServerSocket::getLocalPort).toList();
        } finally {
            for (ServerSocket s : sockets) s.close();
        }
    }
}
