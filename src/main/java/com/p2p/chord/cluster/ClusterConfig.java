package com.p2p.chord.cluster;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

/**
 * A cluster definition, read from a Java properties file:
 *
 * <pre>
 * # Instances, in start order (required). The first one is the seed unless cluster.seed says otherwise.
 * cluster.instances=node1,node2,node3
 * cluster.seed=node1
 *
 * # Per instance: Chord address host:port (required) and HTTP gateway host:port (optional).
 * instance.node1.address=127.0.0.1:9001
 * instance.node1.http=127.0.0.1:8081
 *
 * # Optional cluster-mode settings (defaults shown).
 * cluster.log.dir=logs
 * cluster.jvm.options=-Xmx256m
 * cluster.startup.timeout.seconds=60
 * cluster.join.timeout.seconds=60
 * </pre>
 *
 * Unknown keys, instances that are configured but not listed, duplicate addresses and malformed values are rejected
 * with a descriptive {@link IllegalArgumentException}, so typos fail fast instead of producing a half-working ring.
 */
public final class ClusterConfig {
    static final String INSTANCES = "cluster.instances";
    static final String SEED = "cluster.seed";
    static final String LOG_DIR = "cluster.log.dir";
    static final String JVM_OPTIONS = "cluster.jvm.options";
    static final String STARTUP_TIMEOUT = "cluster.startup.timeout.seconds";
    static final String JOIN_TIMEOUT = "cluster.join.timeout.seconds";
    private static final Set<String> CLUSTER_KEYS =
            Set.of(INSTANCES, SEED, LOG_DIR, JVM_OPTIONS, STARTUP_TIMEOUT, JOIN_TIMEOUT);
    private static final Set<String> INSTANCE_KEYS = Set.of("address", "http");

    private final Path source;
    private final Map<String, InstanceConfig> instances; // insertion order = start order
    private final String seedId;
    private final Path logDir;
    private final List<String> jvmOptions;
    private final Duration startupTimeout;
    private final Duration joinTimeout;

    private ClusterConfig(Path source, Map<String, InstanceConfig> instances, String seedId, Path logDir,
                          List<String> jvmOptions, Duration startupTimeout, Duration joinTimeout) {
        this.source = source;
        this.instances = instances;
        this.seedId = seedId;
        this.logDir = logDir;
        this.jvmOptions = jvmOptions;
        this.startupTimeout = startupTimeout;
        this.joinTimeout = joinTimeout;
    }

    public static ClusterConfig load(Path file) throws IOException {
        Path absolute = file.toAbsolutePath().normalize();
        if (!Files.isRegularFile(absolute)) {
            throw new IllegalArgumentException("Config file not found: " + absolute);
        }
        try (Reader r = Files.newBufferedReader(absolute, StandardCharsets.UTF_8)) {
            return parse(r, absolute);
        }
    }

    public static ClusterConfig parse(String text) {
        try {
            return parse(new StringReader(text), null);
        } catch (IOException e) {
            throw new IllegalStateException(e); // cannot happen for a StringReader
        }
    }

    private static ClusterConfig parse(Reader reader, Path source) throws IOException {
        Properties p = new Properties();
        p.load(reader);
        String where = source == null ? "config" : source.toString();

        String listed = trimmed(p, INSTANCES);
        if (listed == null || listed.isEmpty()) {
            throw new IllegalArgumentException(where + ": '" + INSTANCES + "' must list at least one instance id");
        }
        List<String> ids = new ArrayList<>();
        for (String id : listed.split(",")) {
            id = id.trim();
            if (!id.matches("[A-Za-z0-9_-]+")) {
                throw new IllegalArgumentException(where + ": invalid instance id '" + id
                        + "' in " + INSTANCES + " (allowed: letters, digits, '_' and '-')");
            }
            if (ids.contains(id)) throw new IllegalArgumentException(where + ": instance '" + id + "' listed twice");
            ids.add(id);
        }

        // Reject unknown / misspelled keys and instances that are configured but not listed.
        Set<String> problems = new TreeSet<>();
        for (String key : p.stringPropertyNames()) {
            if (key.startsWith("cluster.")) {
                if (!CLUSTER_KEYS.contains(key)) problems.add("unknown key '" + key + "'");
            } else if (key.startsWith("instance.")) {
                String rest = key.substring("instance.".length());
                int dot = rest.indexOf('.');
                String id = dot < 0 ? rest : rest.substring(0, dot);
                String attr = dot < 0 ? "" : rest.substring(dot + 1);
                if (!ids.contains(id)) {
                    problems.add("'" + key + "' configures instance '" + id + "' which is not listed in " + INSTANCES);
                } else if (!INSTANCE_KEYS.contains(attr)) {
                    problems.add("unknown key '" + key + "' (instance keys: " + new TreeSet<>(INSTANCE_KEYS) + ")");
                }
            } else {
                problems.add("unknown key '" + key + "'");
            }
        }
        if (!problems.isEmpty()) throw new IllegalArgumentException(where + ": " + String.join("; ", problems));

        Map<String, InstanceConfig> instances = new LinkedHashMap<>();
        Set<String> usedAddresses = new HashSet<>();
        for (String id : ids) {
            String addressKey = "instance." + id + ".address";
            String address = trimmed(p, addressKey);
            if (address == null) throw new IllegalArgumentException(where + ": missing '" + addressKey + "=host:port'");
            HostPort chord = HostPort.parse(address, where + ": " + addressKey);

            String httpKey = "instance." + id + ".http";
            String http = trimmed(p, httpKey);
            HostPort httpAddr = (http == null || http.isEmpty()) ? null : HostPort.parse(http, where + ": " + httpKey);

            for (HostPort hp : httpAddr == null ? List.of(chord) : List.of(chord, httpAddr)) {
                if (!usedAddresses.add(hp.host() + ":" + hp.port())) {
                    throw new IllegalArgumentException(where + ": address " + hp.host() + ":" + hp.port()
                            + " of instance '" + id + "' is already used by another instance/endpoint");
                }
            }
            instances.put(id, new InstanceConfig(id, chord.host(), chord.port(),
                    httpAddr == null ? null : httpAddr.host(), httpAddr == null ? 0 : httpAddr.port()));
        }

        String seed = trimmed(p, SEED);
        if (seed == null || seed.isEmpty()) seed = ids.get(0);
        if (!instances.containsKey(seed)) {
            throw new IllegalArgumentException(where + ": " + SEED + "=" + seed + " is not a listed instance");
        }

        String logDir = trimmed(p, LOG_DIR);
        String jvm = trimmed(p, JVM_OPTIONS);
        return new ClusterConfig(source, instances, seed,
                Path.of(logDir == null || logDir.isEmpty() ? "logs" : logDir),
                jvm == null || jvm.isBlank() ? List.of("-Xmx256m") : Arrays.asList(jvm.trim().split("\\s+")),
                seconds(p, STARTUP_TIMEOUT, 60, where), seconds(p, JOIN_TIMEOUT, 60, where));
    }

    private static String trimmed(Properties p, String key) {
        String v = p.getProperty(key);
        return v == null ? null : v.trim();
    }

    private static Duration seconds(Properties p, String key, int def, String where) {
        String v = trimmed(p, key);
        if (v == null || v.isEmpty()) return Duration.ofSeconds(def);
        try {
            long s = Long.parseLong(v);
            if (s <= 0) throw new NumberFormatException();
            return Duration.ofSeconds(s);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(where + ": " + key + " must be a positive number of seconds, got '"
                    + v + "'");
        }
    }

    /** The file this config was loaded from ({@code null} if parsed from a string). */
    public Path source() {
        return source;
    }

    /** All instances in start order. */
    public List<InstanceConfig> instances() {
        return List.copyOf(instances.values());
    }

    public InstanceConfig instance(String id) {
        InstanceConfig instance = instances.get(id);
        if (instance == null) {
            throw new IllegalArgumentException("Unknown instance '" + id + "'; configured instances: "
                    + instances.keySet());
        }
        return instance;
    }

    public InstanceConfig seed() {
        return instances.get(seedId);
    }

    public Path logDir() {
        return logDir;
    }

    public List<String> jvmOptions() {
        return jvmOptions;
    }

    public Duration startupTimeout() {
        return startupTimeout;
    }

    public Duration joinTimeout() {
        return joinTimeout;
    }

    /** A {@code host:port} pair; IPv6 literals may be written in brackets, e.g. {@code [::1]:9001}. */
    record HostPort(String host, int port) {
        static HostPort parse(String value, String context) {
            int colon = value.lastIndexOf(':');
            if (colon <= 0 || colon == value.length() - 1) {
                throw new IllegalArgumentException(context + " must be host:port, got '" + value + "'");
            }
            String host = value.substring(0, colon).trim();
            if (host.startsWith("[") && host.endsWith("]")) host = host.substring(1, host.length() - 1);
            int port;
            try {
                port = Integer.parseInt(value.substring(colon + 1).trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(context + ": invalid port in '" + value + "'");
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException(context + ": port must be 1-65535, got " + port);
            }
            if (host.isEmpty()) throw new IllegalArgumentException(context + ": empty host in '" + value + "'");
            return new HostPort(host, port);
        }
    }
}
