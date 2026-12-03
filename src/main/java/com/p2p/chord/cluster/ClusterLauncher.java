package com.p2p.chord.cluster;

import com.p2p.chord.Application;
import com.p2p.chord.client.ChordClient;
import com.p2p.chord.ring.NodeInfo;

import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Cluster mode: starts every instance of a {@link ClusterConfig} that lives on this machine, <b>each in its own JVM
 * process</b> ({@code Application node --config <file> --id <id>}), and supervises them.
 *
 * <p>Instances whose host is not an address of this machine are skipped (start them on their own machine with the
 * {@code node} command / {@code chord.sh <config> <id>}); they still count as ring members when waiting for the
 * ring to become stable. Each child's output goes to {@code <log dir>/<id>.log}.
 */
public final class ClusterLauncher implements AutoCloseable {
    /** One started child JVM. */
    public record LaunchedInstance(InstanceConfig config, Process process, Path log) {
    }

    private final ClusterConfig config;
    private final PrintStream out;
    private final List<LaunchedInstance> launched = new ArrayList<>();
    private volatile boolean closing;

    private ClusterLauncher(ClusterConfig config, PrintStream out) {
        this.config = config;
        this.out = out;
    }

    /**
     * Starts the local instances (seed first) and returns once each of them answers on its Chord port.
     *
     * @param logDir where the per-instance logs go (usually {@link ClusterConfig#logDir()})
     * @param out    progress messages
     */
    public static ClusterLauncher start(ClusterConfig config, Path logDir, PrintStream out)
            throws IOException, InterruptedException {
        if (config.source() == null) {
            throw new IllegalArgumentException("Cluster mode needs a config file (the instances read it, too)");
        }
        Files.createDirectories(logDir);
        ClusterLauncher launcher = new ClusterLauncher(config, out);
        try {
            List<InstanceConfig> local = new ArrayList<>();
            for (InstanceConfig instance : config.instances()) {
                if (isLocalAddress(instance.host())) {
                    local.add(instance);
                } else {
                    out.printf("[cluster] skipping %s: %s is not an address of this machine; start it there with: "
                            + "chord <config> %s%n", instance.id(), instance.host(), instance.id());
                }
            }
            if (local.isEmpty()) {
                throw new IllegalStateException("None of the configured instances has a host on this machine: "
                        + config.instances().stream().map(InstanceConfig::address).toList());
            }

            // Seed first (if it is ours), so the others can join right away; the others start in parallel.
            InstanceConfig seed = config.seed();
            if (local.remove(seed)) {
                launcher.awaitUp(launcher.launch(seed, logDir));
            }
            List<LaunchedInstance> others = new ArrayList<>();
            for (InstanceConfig instance : local) others.add(launcher.launch(instance, logDir));
            for (LaunchedInstance instance : others) launcher.awaitUp(instance);
            return launcher;
        } catch (IOException | InterruptedException | RuntimeException e) {
            launcher.close();
            throw e;
        }
    }

    private LaunchedInstance launch(InstanceConfig instance, Path logDir) throws IOException {
        Path log = logDir.resolve(instance.id() + ".log").toAbsolutePath();
        List<String> command = JavaProcess.command(config.jvmOptions(), Application.class,
                List.of("node", "--config", config.source().toString(), "--id", instance.id()));
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        LaunchedInstance launchedInstance = new LaunchedInstance(instance, process, log);
        launched.add(launchedInstance);
        process.onExit().thenAccept(p -> {
            if (!closing) {
                out.printf("[cluster] WARNING: %s (pid %d) exited with code %d; see %s%n",
                        instance.id(), p.pid(), p.exitValue(), log);
            }
        });
        out.printf("[cluster] started %s pid=%d chord=%s http=%s log=%s%n", instance.id(), process.pid(),
                instance.address(), instance.hasHttp() ? instance.httpBaseUrl() : "-", log);
        return launchedInstance;
    }

    /** Waits until the instance answers PING; fails fast with its log if the JVM dies. */
    private void awaitUp(LaunchedInstance instance) throws IOException, InterruptedException {
        ChordClient client = new ChordClient();
        NodeInfo node = instance.config().nodeInfo();
        long deadline = System.nanoTime() + config.joinTimeout().toNanos();
        while (!client.ping(node)) {
            if (!instance.process().isAlive()) {
                throw new IllegalStateException("Instance " + instance.config().id() + " exited with code "
                        + instance.process().exitValue() + ":\n" + Files.readString(instance.log()).strip());
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Instance " + instance.config().id() + " did not answer on "
                        + instance.config().address() + " within " + config.joinTimeout().toSeconds() + "s; see "
                        + instance.log());
            }
            Thread.sleep(100);
        }
    }

    /** Waits until all configured instances (local and remote) form a correct ring. */
    public RingInspector.Status awaitStableRing(Duration timeout) throws InterruptedException {
        return ringInspector().awaitStable(timeout);
    }

    public RingInspector ringInspector() {
        return new RingInspector(config.instances().stream().map(InstanceConfig::nodeInfo).toList());
    }

    public List<LaunchedInstance> instances() {
        return List.copyOf(launched);
    }

    /** Blocks until every child JVM has exited. */
    public void awaitExit() {
        CompletableFuture.allOf(launched.stream().map(l -> l.process().onExit()).toArray(CompletableFuture[]::new))
                .join();
    }

    /** Stops all child JVMs: SIGTERM (clean shutdown), then a forced kill after 10 s. Idempotent. */
    @Override
    public synchronized void close() {
        if (closing) return;
        closing = true;
        for (LaunchedInstance l : launched) l.process().destroy();
        for (LaunchedInstance l : launched) {
            try {
                if (!l.process().waitFor(10, TimeUnit.SECONDS)) {
                    l.process().destroyForcibly().waitFor(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                l.process().destroyForcibly();
            }
        }
    }

    /** {@code true} if {@code host} resolves to an address of one of this machine's network interfaces. */
    static boolean isLocalAddress(String host) {
        try {
            for (InetAddress a : InetAddress.getAllByName(host)) {
                if (a.isAnyLocalAddress() || a.isLoopbackAddress() || NetworkInterface.getByInetAddress(a) != null) {
                    return true;
                }
            }
            return false;
        } catch (IOException e) {
            return false;
        }
    }
}
