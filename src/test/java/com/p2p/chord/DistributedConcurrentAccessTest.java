package com.p2p.chord;

import com.p2p.chord.client.ChordClient;
import com.p2p.chord.cluster.ClusterConfig;
import com.p2p.chord.cluster.ClusterLauncher;
import com.p2p.chord.cluster.InstanceConfig;
import com.p2p.chord.cluster.RingInspector;
import com.p2p.chord.ring.ChordId;
import com.p2p.chord.ring.NodeInfo;
import com.p2p.chord.tools.LoadClientRunner;
import com.p2p.chord.tools.LoadClientRunner.ClientResult;
import com.p2p.chord.tools.WorkloadValues;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Comparator;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * End-to-end tests of distributed, simultaneous access: a {@value #NODE_COUNT}-node ring started in cluster mode
 * ({@link ClusterLauncher}, the same code path as {@code bin/chord.sh}) so that every node is a separate JVM process,
 * driven by several {@code LoadClient} JVM processes (each running several threads) that are released at the same
 * instant. Afterwards the test JVM (yet another process) verifies the resulting state through every node.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DisplayName("Distributed, simultaneous access from multiple client processes")
class DistributedConcurrentAccessTest {
    private static final int NODE_COUNT = 4;
    private static final Duration RING_STABILIZATION_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration CLIENT_TIMEOUT = Duration.ofSeconds(60);

    private final ChordClient wire = new ChordClient();
    private ClusterLauncher cluster;
    private List<NodeInfo> nodes;
    private RingInspector ring;
    private LoadClientRunner loadClients;

    @BeforeAll
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void startRingOfNodeProcesses() throws Exception {
        Path logDir = Path.of(System.getProperty("basedir", "."), "target", "distributed-test-logs",
                getClass().getSimpleName());
        deleteDirectory(logDir);
        Files.createDirectories(logDir);

        StringBuilder config = new StringBuilder("cluster.instances=");
        List<Integer> ports = freePorts(NODE_COUNT);
        for (int i = 0; i < NODE_COUNT; i++) config.append(i == 0 ? "" : ",").append("node").append(i);
        config.append('\n');
        for (int i = 0; i < NODE_COUNT; i++) {
            config.append("instance.node").append(i).append(".address=127.0.0.1:").append(ports.get(i)).append('\n');
        }
        config.append("cluster.jvm.options=-Xmx128m\n");
        Path configFile = Files.writeString(logDir.resolve("cluster.properties"), config);

        ClusterConfig clusterConfig = ClusterConfig.load(configFile);
        cluster = ClusterLauncher.start(clusterConfig, logDir, System.out);
        RingInspector.Status status = cluster.awaitStableRing(RING_STABILIZATION_TIMEOUT);
        assertTrue(status.stable(), "Ring did not stabilize within " + RING_STABILIZATION_TIMEOUT + ":"
                + status.description());

        nodes = clusterConfig.instances().stream().map(InstanceConfig::nodeInfo).toList();
        ring = cluster.ringInspector();
        loadClients = new LoadClientRunner(logDir);
    }

    @AfterAll
    void stopRing() {
        if (cluster != null) cluster.close();
    }

    @Test
    @DisplayName("cluster mode runs every node in its own JVM process")
    void everyNodeRunsInItsOwnProcess() {
        List<ClusterLauncher.LaunchedInstance> instances = cluster.instances();
        assertEquals(NODE_COUNT, instances.size());
        Set<Long> pids = new HashSet<>();
        for (ClusterLauncher.LaunchedInstance instance : instances) {
            assertTrue(instance.process().isAlive(), () -> instance.config().id() + " is not running");
            pids.add(instance.process().pid());
        }
        pids.add(ProcessHandle.current().pid());
        assertEquals(NODE_COUNT + 1, pids.size(), "test JVM and node JVMs must all be distinct processes");
    }

    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    @DisplayName("every node process routes every key to the same, correct owner")
    void allNodeProcessesAgreeOnKeyOwnership() throws Exception {
        for (int i = 0; i < 100; i++) {
            String key = "routing-probe-" + i;
            NodeInfo expected = expectedOwner(key);
            for (NodeInfo entry : nodes) {
                assertEquals(expected, wire.ownerOf(entry, key),
                        () -> "owner of '" + key + "' as resolved by " + RingInspector.describe(entry));
            }
        }
    }

    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    @DisplayName("concurrent writers in separate processes: every write is durable and visible through every node")
    void concurrentClientProcessesWritingDisjointKeys() throws Exception {
        int clients = 4, threads = 4, keysPerThread = 25;
        List<List<String>> args = new ArrayList<>();
        for (int c = 0; c < clients; c++) {
            args.add(List.of("mode=unique", "client=" + c, "threads=" + threads, "ops=" + keysPerThread,
                    "nodes=" + nodesArgument()));
        }

        List<ClientResult> results = loadClients.runSimultaneously("disjoint", args, CLIENT_TIMEOUT);

        assertAllSucceeded(results);
        for (ClientResult r : results) {
            assertEquals((long) threads * keysPerThread, r.resultField("ops"), () -> "operations of " + r);
        }

        // Independent verification from this JVM, for every key written by the client processes:
        //  - it is stored on exactly one node process, the one owning its hash (no lost or misrouted writes);
        //  - a routed read through an entry node other than the ones the writer used returns the exact value.
        List<String> problems = new CopyOnWriteArrayList<>();
        Set<NodeInfo> owners = ConcurrentHashMap.newKeySet();
        List<Callable<Void>> checks = new ArrayList<>();
        for (int c = 0; c < clients; c++) {
            for (int t = 0; t < threads; t++) {
                for (int i = 0; i < keysPerThread; i++) {
                    String key = WorkloadValues.uniqueKey(c, t, i);
                    String expected = WorkloadValues.uniqueValue(c, t, i);
                    NodeInfo readEntry = nodes.get((c + t + i + 3) % NODE_COUNT);
                    checks.add(() -> {
                        NodeInfo owner = expectedOwner(key);
                        owners.add(owner);
                        for (NodeInfo node : nodes) {
                            String stored = wire.getDirectString(node, key);
                            String want = node.equals(owner) ? expected : null;
                            if (!Objects.equals(want, stored)) {
                                problems.add(key + " on " + RingInspector.describe(node) + ": expected "
                                        + want + " but found " + stored);
                            }
                        }
                        String routed = wire.getString(readEntry, key);
                        if (!expected.equals(routed)) problems.add(key + " routed read returned " + routed);
                        return null;
                    });
                }
            }
        }
        runInParallel(checks);
        assertTrue(problems.isEmpty(), () -> problems.size() + " problems, e.g. " + problems.subList(0,
                Math.min(10, problems.size())));
        assertTrue(owners.size() > 1, "keys should be spread over several node processes, got " + owners);
    }

    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    @DisplayName("concurrent writers/readers on the same keys: no torn or stale reads, all nodes converge")
    void concurrentClientProcessesContendingOnSharedKeys() throws Exception {
        int clients = 4, threads = 3, opsPerThread = 60, sharedKeys = 5;
        List<List<String>> args = new ArrayList<>();
        for (int c = 0; c < clients; c++) {
            args.add(List.of("mode=shared", "client=" + c, "threads=" + threads, "ops=" + opsPerThread,
                    "keys=" + sharedKeys, "pad=256", "nodes=" + nodesArgument()));
        }

        List<ClientResult> results = loadClients.runSimultaneously("shared", args, CLIENT_TIMEOUT);

        assertAllSucceeded(results);
        Set<String> writers = new HashSet<>();
        for (int c = 0; c < clients; c++) {
            for (int t = 0; t < threads; t++) writers.add("c" + c + "t" + t);
        }
        for (int k = 0; k < sharedKeys; k++) {
            String key = "shared-" + k;
            String reference = wire.getString(nodes.get(0), key);
            assertNotNull(reference, key + " should hold the last write");
            WorkloadValues.Version v = WorkloadValues.parseVersioned(reference); // throws if torn/corrupted
            assertTrue(writers.contains(v.writer()), () -> key + " written by unknown writer " + v);
            assertTrue(v.seq() >= 0 && v.seq() < opsPerThread, () -> key + " has impossible version " + v);
            for (NodeInfo entry : nodes) {
                assertEquals(reference, wire.getString(entry, key),
                        () -> key + " read via " + RingInspector.describe(entry) + " diverges");
            }
        }
    }

    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    @DisplayName("reader processes see monotonic, untorn versions while a writer process updates a key")
    void readerProcessesRunningConcurrentlyWithWriterProcess() throws Exception {
        int versions = 300, readerProcesses = 3, readerThreads = 2;
        String key = "counter";
        List<List<String>> args = new ArrayList<>();
        // 8 KiB values: each frame spans several TCP segments, so framing bugs would surface as torn values.
        args.add(List.of("mode=counter-writer", "ops=" + versions, "key=" + key, "pad=8192",
                "nodes=" + nodesArgument()));
        for (int r = 0; r < readerProcesses; r++) {
            args.add(List.of("mode=counter-reader", "client=" + r, "threads=" + readerThreads, "key=" + key,
                    "target=" + versions, "timeoutMs=" + CLIENT_TIMEOUT.toMillis() / 2,
                    "nodes=" + nodesArgument()));
        }

        List<ClientResult> results = loadClients.runSimultaneously("counter", args, CLIENT_TIMEOUT);

        assertAllSucceeded(results);
        assertEquals(versions, results.get(0).resultField("ops"), "writes performed by the writer process");
        long versionsSeenByReaders = 0;
        for (ClientResult reader : results.subList(1, results.size())) {
            versionsSeenByReaders = Math.max(versionsSeenByReaders, reader.resultField("versions"));
        }
        // Proves the reader and writer processes genuinely overlapped (readers saw the value change under them).
        assertTrue(versionsSeenByReaders > 1,
                "readers should observe intermediate versions while the writer runs, saw " + versionsSeenByReaders);
        for (NodeInfo entry : nodes) {
            assertEquals(versions, WorkloadValues.parseVersioned(wire.getString(entry, key)).seq(),
                    () -> "final version read via " + RingInspector.describe(entry));
        }
    }

    private static void runInParallel(List<Callable<Void>> tasks) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            for (Future<Void> f : pool.invokeAll(tasks)) f.get();
        } finally {
            pool.shutdownNow();
        }
    }

    /** The Chord owner of a key: the first node clockwise whose id is >= hash(key). */
    private NodeInfo expectedOwner(String key) {
        return ring.expectedOwner(ChordId.hash(key).value());
    }

    private String nodesArgument() {
        return nodes.stream().map(n -> n.host() + ":" + n.port()).collect(Collectors.joining(","));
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

    private static void deleteDirectory(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        try (var paths = Files.walk(dir)) {
            for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
        }
    }

    private static void assertAllSucceeded(List<ClientResult> results) {
        List<ClientResult> failed = results.stream().filter(r -> !r.succeeded()).toList();
        if (!failed.isEmpty()) {
            fail(failed.size() + " of " + results.size() + " client processes failed:\n" + failed);
        }
    }
}
