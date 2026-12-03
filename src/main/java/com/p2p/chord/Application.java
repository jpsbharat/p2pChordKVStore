package com.p2p.chord;

import com.p2p.chord.cluster.ClusterConfig;
import com.p2p.chord.cluster.ClusterLauncher;
import com.p2p.chord.cluster.InstanceConfig;
import com.p2p.chord.cluster.NodeRunner;
import com.p2p.chord.cluster.RingInspector;
import com.p2p.chord.ring.ChordNode;
import com.p2p.chord.ring.NodeInfo;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * Entry point.
 *
 * <pre>
 * java -jar app.jar cluster --config &lt;file&gt;            cluster mode: every instance of the config that lives on
 *                                                     this machine, each in its own JVM (see bin/chord.sh|cmd)
 * java -jar app.jar node --config &lt;file&gt; --id &lt;id&gt;    a single instance of the config, in this JVM
 * java -jar app.jar help
 * java -jar app.jar                                  local 3-node demo, or one node configured through
 *                                                     CHORD_* environment variables if CHORD_POD_MODE=true
 * </pre>
 */
public class Application {
    private static final String USAGE = """
            Usage:
              java -jar p2pChordKVStore.jar cluster --config <file>           start every instance of <file> that lives on
                                                                              this machine, each in its own JVM
              java -jar p2pChordKVStore.jar node --config <file> --id <id>    start one instance of <file> in this JVM
              java -jar p2pChordKVStore.jar help                              show this help
              java -jar p2pChordKVStore.jar                                   local 3-node demo (or pod mode when
                                                                              CHORD_POD_MODE=true)
            Scripts: bin/chord.sh <config-file> [instance-id]   |   bin\\chord.cmd <config-file> [instance-id]
            """;

    public static void main(String[] args) throws Exception {
        String command = args.length == 0 ? "" : args[0];
        try {
            switch (command) {
                case "cluster" -> runCluster(options(args, "--config"));
                case "node" -> runNode(options(args, "--config", "--id"));
                case "help", "--help", "-h" -> System.out.print(USAGE);
                default -> {
                    // No command (or a legacy argument such as the port in `java -jar app.jar 9001`, which was never
                    // used): keep the original behaviour.
                    if ("true".equalsIgnoreCase(System.getenv("CHORD_POD_MODE"))) {
                        runPodMode();
                    } else {
                        runLocalDemo();
                    }
                }
            }
        } catch (UsageException e) {
            System.err.println("error: " + e.getMessage());
            System.err.print(USAGE);
            System.exit(2);
        } catch (IllegalArgumentException e) { // invalid config file / unknown instance
            System.err.println("error: " + e.getMessage());
            System.exit(2);
        } catch (IllegalStateException | IOException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(1);
        }
    }

    // --- cluster mode ---

    private static void runCluster(Map<String, String> options) throws IOException, InterruptedException {
        ClusterConfig config = ClusterConfig.load(Path.of(options.get("--config")));
        System.out.printf("[cluster] config %s: %d instance(s), seed %s%n", config.source(),
                config.instances().size(), config.seed().id());

        ClusterLauncher launcher = ClusterLauncher.start(config, config.logDir(), System.out);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[cluster] stopping all instances...");
            launcher.close();
        }, "chord-cluster-shutdown"));

        RingInspector.Status status = launcher.awaitStableRing(config.startupTimeout());
        if (status.stable()) {
            printReady(config);
        } else {
            System.out.printf("[cluster] WARNING: ring not stable after %ds (instances on other machines may not be "
                    + "running yet); still waiting:%s%n", config.startupTimeout().toSeconds(), status.description());
            Thread waiter = new Thread(() -> {
                try {
                    while (!launcher.awaitStableRing(Duration.ofSeconds(30)).stable()) {
                        // keep waiting
                    }
                    printReady(config);
                } catch (InterruptedException ignored) {
                }
            }, "chord-cluster-ready-waiter");
            waiter.setDaemon(true);
            waiter.start();
        }

        launcher.awaitExit();
        System.out.println("[cluster] all local instances have exited");
    }

    private static void printReady(ClusterConfig config) {
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("[cluster] READY: %d instance(s) form a stable ring. Press Ctrl+C to stop.%n",
                config.instances().size()));
        for (InstanceConfig instance : config.instances()) {
            if (instance.hasHttp()) {
                sb.append(String.format("[cluster]   %-10s GET %s/kv/{key}%n", instance.id(), instance.httpBaseUrl()));
            }
        }
        System.out.print(sb);
        System.out.flush();
    }

    // --- single instance ---

    private static void runNode(Map<String, String> options) throws IOException, InterruptedException {
        ClusterConfig config = ClusterConfig.load(Path.of(options.get("--config")));
        InstanceConfig self = config.instance(options.get("--id"));
        InstanceConfig seed = config.seed();
        NodeInfo bootstrap = self.equals(seed) ? null : seed.nodeInfo();

        NodeRunner runner = NodeRunner.start(self, bootstrap, config.joinTimeout());
        System.out.printf("[%s] Chord node listening on %s (ring id %d), %s%n", self.id(), self.address(),
                self.nodeInfo().id().value(), bootstrap == null ? "seed of the ring" : "joined via " + seed.id()
                        + " (" + seed.address() + ")");
        if (self.hasHttp()) {
            System.out.printf("[%s] HTTP gateway: GET %s/kv/{key}%n", self.id(), self.httpBaseUrl());
        }
        runUntilShutdown(runner, self.id());
    }

    private static void runPodMode() throws IOException, InterruptedException {
        Map<String, String> env = System.getenv();
        String host = env.getOrDefault("CHORD_HOST", "0.0.0.0");
        int port = Integer.parseInt(env.getOrDefault("CHORD_PORT", "9001"));
        int httpPort = Integer.parseInt(env.getOrDefault("CHORD_HTTP_PORT", "0"));
        InstanceConfig self = new InstanceConfig("pod", host, port,
                httpPort > 0 ? env.getOrDefault("CHORD_HTTP_HOST", "0.0.0.0") : null, httpPort);

        String bootstrapHost = env.get("CHORD_BOOTSTRAP_HOST");
        NodeInfo bootstrap = null;
        if (bootstrapHost != null && !bootstrapHost.isBlank()) {
            bootstrap = NodeInfo.of(bootstrapHost, Integer.parseInt(env.getOrDefault("CHORD_BOOTSTRAP_PORT", "9001")));
        }
        NodeRunner runner = NodeRunner.start(self, bootstrap, Duration.ofSeconds(60));
        if (bootstrap == null) {
            System.out.println("Chord seed node listening on " + host + ':' + port);
        } else {
            System.out.println("Chord node listening on " + host + ':' + port
                    + "; bootstrapped via " + bootstrap.host() + ':' + bootstrap.port());
        }
        if (self.hasHttp()) System.out.println("HTTP gateway: GET " + self.httpBaseUrl() + "/kv/{key}");
        runUntilShutdown(runner, "pod");
    }

    /** Keeps the JVM alive until SIGTERM / Ctrl+C, then shuts the node down cleanly. */
    private static void runUntilShutdown(NodeRunner runner, String name) throws InterruptedException {
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                runner.close();
            } catch (IOException | RuntimeException e) {
                System.err.println("[" + name + "] error during shutdown: " + e);
            } finally {
                stopped.countDown();
            }
        }, "chord-node-shutdown"));
        stopped.await();
    }

    // --- local demo (unchanged behaviour) ---

    private static void runLocalDemo() throws Exception {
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

    // --- argument parsing ---

    /** A command-line mistake: reported together with the usage text. */
    private static final class UsageException extends IllegalArgumentException {
        UsageException(String message) {
            super(message);
        }
    }

    /** Parses {@code --name value} / {@code --name=value} options after the command; all {@code required} must be present. */
    private static Map<String, String> options(String[] args, String... required) {
        Map<String, String> options = new HashMap<>();
        for (int i = 1; i < args.length; i++) {
            String arg = args[i];
            if (!arg.startsWith("--")) throw new UsageException("unexpected argument '" + arg + "'");
            int eq = arg.indexOf('=');
            if (eq > 0) {
                options.put(arg.substring(0, eq), arg.substring(eq + 1));
            } else if (i + 1 < args.length) {
                options.put(arg, args[++i]);
            } else {
                throw new UsageException("missing value for " + arg);
            }
        }
        for (String name : required) {
            String value = options.get(name);
            if (value == null || value.isBlank()) {
                throw new UsageException("missing required option " + name);
            }
        }
        for (String name : options.keySet()) {
            if (!List.of(required).contains(name)) {
                throw new UsageException("unknown option " + name);
            }
        }
        return options;
    }
}
