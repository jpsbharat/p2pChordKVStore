package com.p2p.chord;

import com.p2p.chord.cluster.ClusterConfig;
import com.p2p.chord.cluster.InstanceConfig;
import com.p2p.chord.cluster.JavaProcess;
import com.p2p.chord.cluster.RingInspector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Runs the real start script against a generated config: {@code bin/chord.sh} on Linux/macOS, {@code bin\chord.cmd}
 * on Windows. The script runs the freshly compiled classes ({@code CHORD_CLASSPATH}) with the test's JDK.
 */
@Timeout(value = 3, unit = TimeUnit.MINUTES)
class ClusterModeScriptTest {
    private static final boolean WINDOWS = System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("win");
    private static final Path PROJECT_DIR = Path.of(System.getProperty("basedir", ".")).toAbsolutePath();
    private static final Pattern STARTED = Pattern.compile("\\[cluster] started (\\S+) pid=(\\d+) ");

    private final List<ScriptRun> runs = new ArrayList<>();
    /** Instance JVMs seen in script output; killed after each test even if their supervisor is already gone. */
    private final Set<Long> instancePids = new HashSet<>();

    @TempDir
    Path dir;

    @AfterEach
    void stopEverything() {
        for (ScriptRun run : runs) run.kill();
        for (long pid : instancePids) ProcessHandle.of(pid).ifPresent(ProcessHandle::destroyForcibly);
    }

    @Test
    void clusterModeStartsEveryInstanceInItsOwnJvmAndServesTheUrl() throws Exception {
        ClusterConfig config = writeConfig(3);

        ScriptRun cluster = start(config.source().toString());
        cluster.awaitLine("[cluster] READY", Duration.ofSeconds(90));

        // one JVM per instance, none of them the script/supervisor itself
        Set<Long> pids = new HashSet<>();
        for (String line : cluster.lines()) {
            Matcher m = STARTED.matcher(line);
            if (m.find()) pids.add(Long.parseLong(m.group(2)));
        }
        instancePids.addAll(pids);
        assertEquals(3, pids.size(), "expected 3 instance JVMs:\n" + cluster.output());
        assertFalse(pids.contains(cluster.process.pid()));
        for (long pid : pids) {
            assertTrue(ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false), "instance pid " + pid);
        }

        // the URL: write through one instance, read through every instance
        List<InstanceConfig> instances = config.instances();
        assertEquals(204, http("PUT", instances.get(0), "user:01", "jpsbharat").status());
        for (InstanceConfig instance : instances) {
            HttpResult r = http("GET", instance, "user:01", null);
            assertEquals(200, r.status(), instance.id());
            assertEquals("jpsbharat", r.body(), instance.id());
        }
        assertEquals(404, http("GET", instances.get(1), "unknown-key", null).status());

        // stopping the cluster stops every instance JVM and frees their ports
        if (!WINDOWS) { // on Windows Process.destroy() is a hard kill, which skips shutdown hooks by design
            cluster.process.destroy(); // SIGTERM, like Ctrl+C
            assertTrue(cluster.process.waitFor(30, TimeUnit.SECONDS), "supervisor did not stop");
            for (long pid : pids) {
                ProcessHandle instance = ProcessHandle.of(pid).orElse(null);
                if (instance == null) continue;
                try {
                    instance.onExit().get(20, TimeUnit.SECONDS);
                } catch (TimeoutException e) {
                    fail("instance JVM " + pid + " is still running 20s after the cluster was stopped");
                }
            }
            for (InstanceConfig instance : instances) {
                assertFalse(isListening(instance.port()), instance.id() + " chord port still open");
                assertFalse(isListening(instance.httpPort()), instance.id() + " http port still open");
            }
        }
    }

    @Test
    void singleInstanceModeStartsOneInstancePerInvocation() throws Exception {
        ClusterConfig config = writeConfig(3);
        // As on a multi-host cluster: one script invocation per instance; non-seed instances wait for the seed,
        // so start them first to prove that the start order does not matter.
        List<InstanceConfig> instances = config.instances();
        List<ScriptRun> nodeRuns = new ArrayList<>(); // node2, node1, node0 (the seed)
        for (InstanceConfig instance : List.of(instances.get(2), instances.get(1), instances.get(0))) {
            nodeRuns.add(start(config.source().toString(), instance.id()));
        }
        for (ScriptRun run : nodeRuns) run.awaitLine("HTTP gateway:", Duration.ofSeconds(90));
        assertTrue(nodeRuns.get(0).output().contains("joined via node0"), nodeRuns.get(0).output());
        assertTrue(nodeRuns.get(2).output().contains("seed of the ring"), nodeRuns.get(2).output());

        RingInspector inspector = new RingInspector(instances.stream().map(InstanceConfig::nodeInfo).toList());
        RingInspector.Status status = inspector.awaitStable(Duration.ofSeconds(60));
        assertTrue(status.stable(), status.description());

        assertEquals(204, http("PUT", instances.get(2), "multi-host", "works").status());
        assertEquals("works", http("GET", instances.get(0), "multi-host", null).body());
    }

    @Test
    void scriptValidatesItsArguments() throws Exception {
        ScriptRun noArgs = start();
        assertEquals(2, noArgs.awaitExit());
        assertTrue(noArgs.output().contains("<config-file>"), noArgs.output());

        ScriptRun help = start("--help");
        assertEquals(0, help.awaitExit());
        assertTrue(help.output().contains("cluster mode"), help.output());

        ScriptRun missing = start(dir.resolve("does-not-exist.properties").toString());
        assertEquals(2, missing.awaitExit());
        assertTrue(missing.output().contains("config file not found"), missing.output());

        Path bad = Files.writeString(dir.resolve("bad.properties"), "cluster.instances=a\ninstance.a.adress=h:1\n");
        ScriptRun invalid = start(bad.toString());
        assertEquals(2, invalid.awaitExit());
        assertTrue(invalid.output().contains("unknown key 'instance.a.adress'"), invalid.output());
        assertFalse(invalid.output().contains("Usage:"), "config errors are not usage errors:\n" + invalid.output());

        ScriptRun unknownInstance = start(writeConfig(1).source().toString(), "nope");
        assertEquals(2, unknownInstance.awaitExit());
        assertTrue(unknownInstance.output().contains("Unknown instance 'nope'"), unknownInstance.output());
    }

    // --- helpers ---

    private ClusterConfig writeConfig(int size) throws IOException {
        List<Integer> ports = freePorts(2 * size);
        StringBuilder sb = new StringBuilder("cluster.instances=");
        for (int i = 0; i < size; i++) sb.append(i == 0 ? "" : ",").append("node").append(i);
        sb.append('\n');
        for (int i = 0; i < size; i++) {
            sb.append("instance.node").append(i).append(".address=127.0.0.1:").append(ports.get(2 * i)).append('\n');
            sb.append("instance.node").append(i).append(".http=127.0.0.1:").append(ports.get(2 * i + 1)).append('\n');
        }
        sb.append("cluster.log.dir=").append(dir.resolve("logs").toString().replace('\\', '/')).append('\n');
        sb.append("cluster.jvm.options=-Xmx128m\n");
        return ClusterConfig.load(Files.writeString(dir.resolve("cluster-" + System.nanoTime() + ".properties"),
                sb));
    }

    private ScriptRun start(String... args) throws IOException {
        List<String> command = new ArrayList<>();
        if (WINDOWS) {
            command.addAll(List.of("cmd.exe", "/c", PROJECT_DIR.resolve("bin").resolve("chord.cmd").toString()));
        } else {
            command.addAll(List.of("sh", PROJECT_DIR.resolve("bin").resolve("chord.sh").toString()));
        }
        command.addAll(List.of(args));
        ProcessBuilder pb = new ProcessBuilder(command).redirectErrorStream(true).directory(dir.toFile());
        pb.environment().put("CHORD_CLASSPATH", JavaProcess.codeLocation().toString());
        pb.environment().put("JAVA_HOME", System.getProperty("java.home"));
        pb.environment().remove("JAVA_OPTS");
        ScriptRun run = new ScriptRun(pb.start());
        runs.add(run);
        return run;
    }

    private static final class ScriptRun {
        final Process process;
        private final List<String> lines = Collections.synchronizedList(new ArrayList<>());
        private final Thread pump;

        ScriptRun(Process process) {
            this.process = process;
            this.pump = new Thread(() -> {
                try (BufferedReader r = new BufferedReader(
                        new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = r.readLine()) != null) lines.add(line);
                } catch (IOException ignored) {
                }
            });
            pump.setDaemon(true);
            pump.start();
        }

        List<String> lines() {
            synchronized (lines) {
                return List.copyOf(lines);
            }
        }

        String output() {
            return String.join("\n", lines());
        }

        void awaitLine(String fragment, Duration timeout) throws InterruptedException {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (lines().stream().noneMatch(l -> l.contains(fragment))) {
                if (!process.isAlive()) {
                    pump.join(2_000);
                    fail("script exited with " + process.exitValue() + " before printing '" + fragment + "':\n"
                            + output());
                }
                if (System.nanoTime() > deadline) fail("no '" + fragment + "' within " + timeout + ":\n" + output());
                Thread.sleep(100);
            }
        }

        int awaitExit() throws InterruptedException {
            if (!process.waitFor(60, TimeUnit.SECONDS)) fail("script did not exit:\n" + output());
            pump.join(5_000);
            return process.exitValue();
        }

        /** Kills the script and everything it started (instance JVMs included). */
        void kill() {
            List<ProcessHandle> tree = new ArrayList<>(process.descendants().toList());
            tree.add(process.toHandle());
            tree.forEach(ProcessHandle::destroy);
            for (ProcessHandle h : tree) {
                try {
                    h.onExit().get(10, TimeUnit.SECONDS);
                } catch (Exception e) {
                    h.destroyForcibly();
                }
            }
        }
    }

    private record HttpResult(int status, String body) {
    }

    private static HttpResult http(String method, InstanceConfig instance, String key, String body) throws IOException {
        HttpURLConnection c = (HttpURLConnection) URI.create(instance.httpBaseUrl() + "/kv/" + key).toURL()
                .openConnection();
        c.setRequestMethod(method);
        c.setConnectTimeout(5_000);
        c.setReadTimeout(15_000);
        if (body != null) {
            c.setDoOutput(true);
            c.getOutputStream().write(body.getBytes(StandardCharsets.UTF_8));
            c.getOutputStream().close();
        }
        int status = c.getResponseCode();
        InputStream in = status >= 400 ? c.getErrorStream() : c.getInputStream();
        return new HttpResult(status, in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8));
    }

    private static boolean isListening(int port) {
        try (Socket ignored = new Socket("127.0.0.1", port)) {
            return true;
        } catch (IOException e) {
            return false;
        }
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
