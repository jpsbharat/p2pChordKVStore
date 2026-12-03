package com.p2p.chord.http;

import com.p2p.chord.ring.ChordNode;
import com.p2p.chord.ring.NodeInfo;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * HTTP front door of a node (JDK built-in {@code com.sun.net.httpserver}, no extra dependencies).
 *
 * <table>
 *   <caption>Endpoints</caption>
 *   <tr><td>{@code GET /kv/{key}}</td><td>200 + the value as {@code text/plain; charset=UTF-8}, or 404</td></tr>
 *   <tr><td>{@code PUT /kv/{key}} (or POST)</td><td>stores the UTF-8 request body as the value; 204</td></tr>
 *   <tr><td>{@code GET /health}</td><td>200 + JSON with this node's address, id, successor and predecessor</td></tr>
 * </table>
 *
 * The key is the URL path after {@code /kv/}, percent-decoded (so {@code /kv/user%3A01} is key {@code user:01};
 * slashes are allowed: {@code /kv/a/b} is key {@code a/b}). Requests are routed through the local {@link ChordNode},
 * so every gateway of the ring serves every key, wherever it is stored.
 */
public final class HttpGateway implements AutoCloseable {
    /**
     * Keys + values must fit in one Chord frame, which a node buffers in a 64 KiB read buffer; larger frames would
     * stall that connection. Leave headroom for the frame header and key.
     */
    public static final int MAX_VALUE_BYTES = 60 * 1024;
    public static final int MAX_KEY_BYTES = 1024;
    private static final String KV_PREFIX = "/kv/";

    private final ChordNode node;
    private final HttpServer server;
    private final ExecutorService executor;

    private HttpGateway(ChordNode node, HttpServer server, ExecutorService executor) {
        this.node = node;
        this.server = server;
        this.executor = executor;
    }

    /** Starts a gateway for {@code node} listening on {@code host:port} ({@code port 0} = any free port). */
    public static HttpGateway start(ChordNode node, String host, int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(host, port), 0);
        // Handlers block on Chord RPCs; a bounded pool is fine here (handlers never wait on other gateway requests).
        ExecutorService executor = Executors.newFixedThreadPool(16, r -> {
            Thread t = new Thread(r, "chord-http");
            t.setDaemon(true);
            return t;
        });
        HttpGateway gateway = new HttpGateway(node, server, executor);
        server.createContext("/kv/", gateway::handleKv);
        server.createContext("/health", gateway::handleHealth);
        server.createContext("/", exchange -> send(exchange, 404,
                "Not found. Use GET /kv/{key}, PUT /kv/{key} or GET /health\n"));
        server.setExecutor(executor);
        server.start();
        return gateway;
    }

    /** The port actually bound (useful when started with port 0). */
    public int port() {
        return server.getAddress().getPort();
    }

    private void handleKv(HttpExchange exchange) {
        try {
            String path = exchange.getRequestURI().getPath(); // percent-decoded
            String key = path.length() > KV_PREFIX.length() ? path.substring(KV_PREFIX.length()) : "";
            if (key.isEmpty()) {
                send(exchange, 400, "Missing key: use /kv/{key}\n");
                return;
            }
            if (key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
                send(exchange, 400, "Key longer than " + MAX_KEY_BYTES + " bytes\n");
                return;
            }
            switch (exchange.getRequestMethod()) {
                case "GET" -> {
                    byte[] value = node.get(key);
                    if (value == null) {
                        send(exchange, 404, "Key not found: " + key + "\n");
                    } else {
                        sendBytes(exchange, 200, value);
                    }
                }
                case "PUT", "POST" -> {
                    byte[] value = readBody(exchange.getRequestBody(), MAX_VALUE_BYTES);
                    if (value == null) {
                        send(exchange, 413, "Value larger than " + MAX_VALUE_BYTES + " bytes\n");
                    } else if (value.length == 0) {
                        // The wire protocol encodes "absent" as an empty value, so an empty value could never be read.
                        send(exchange, 400, "Value must not be empty\n");
                    } else {
                        node.put(key, value);
                        exchange.sendResponseHeaders(204, -1);
                    }
                }
                default -> {
                    exchange.getResponseHeaders().set("Allow", "GET, PUT, POST");
                    send(exchange, 405, "Method not allowed\n");
                }
            }
        } catch (IOException e) {
            sendQuietly(exchange, 503, "Chord ring unavailable: " + e.getMessage() + "\n");
        } catch (RuntimeException e) {
            sendQuietly(exchange, 500, "Internal error: " + e + "\n");
        } finally {
            exchange.close();
        }
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                send(exchange, 405, "Method not allowed\n");
                return;
            }
            NodeInfo self = node.getSelf();
            String json = "{\"status\":\"UP\",\"node\":" + describe(self)
                    + ",\"successor\":" + describe(node.getSuccessor())
                    + ",\"predecessor\":" + describe(node.getPredecessor()) + "}\n";
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            byte[] body = json.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
        }
    }

    private static String describe(NodeInfo n) {
        if (n == null) return "null";
        return "{\"address\":\"" + n.host() + ":" + n.port() + "\",\"id\":" + n.id().value() + "}";
    }

    /** Reads at most {@code limit} bytes; returns {@code null} if the body is larger. */
    private static byte[] readBody(InputStream in, int limit) throws IOException {
        byte[] body = in.readNBytes(limit + 1);
        return body.length > limit ? null : body;
    }

    private static void send(HttpExchange exchange, int status, String text) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=UTF-8");
        byte[] body = text.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    private static void sendBytes(HttpExchange exchange, int status, byte[] body) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=UTF-8");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    private static void sendQuietly(HttpExchange exchange, int status, String text) {
        try {
            send(exchange, status, text);
        } catch (IOException | RuntimeException ignored) {
            // headers may already have been sent or the client went away
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
