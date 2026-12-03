package com.p2p.chord.tools;

import com.p2p.chord.client.ChordClient;
import com.p2p.chord.cluster.ClusterConfig;
import com.p2p.chord.cluster.InstanceConfig;
import com.p2p.chord.ring.NodeInfo;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A load-generating and consistency-checking <b>client process</b> for a running ring. It is an external client
 * ({@link ChordClient}), runs several threads, checks what it reads, prints a {@code RESULT ...} line plus up to
 * {@value #MAX_REPORTED_ERRORS} {@code ERROR ...} lines, and exits with status 0 only if no check failed.
 *
 * <pre>
 * java -cp target/p2pChordKVStore-1.0-SNAPSHOT.jar com.p2p.chord.tools.LoadClient \
 *      mode=unique client=0 threads=4 ops=25 config=config/cluster.properties
 * </pre>
 *
 * <p>With {@code gate=stdin} it prints {@code READY} and waits for a {@code GO} line on stdin before starting, so
 * that a coordinator ({@link LoadClientRunner}) can release many client processes at the same instant.
 *
 * <p>Arguments are {@code name=value} pairs:
 * <ul>
 *   <li>{@code mode=unique client= threads= ops= nodes=}: each thread writes {@code ops} keys nobody else writes,
 *       reading each one back through a <em>different</em> entry node right away and again at the end.</li>
 *   <li>{@code mode=shared client= threads= ops= nodes= keys= pad=}: every thread of every process writes to and
 *       reads from the same small set of keys; every read must be a well-formed value and, per writer, must never
 *       go back in time.</li>
 *   <li>{@code mode=counter-writer ops= nodes= key= pad=}: writes versions {@code 1..ops} of one key, sequentially.</li>
 *   <li>{@code mode=counter-reader client= threads= nodes= key= target= timeoutMs=}: reads the key until version
 *       {@code target} is seen; versions must never decrease and values must never be torn.</li>
 * </ul>
 * Entry nodes are given either as {@code nodes=host:port,host:port,...} or as {@code config=<cluster config file>}
 * (all instances of the config).
 */
public final class LoadClient {
    static final int MAX_REPORTED_ERRORS = 20;

    private final Map<String, String> args;
    private final List<NodeInfo> nodes;
    private final ChordClient wire = new ChordClient();
    private final AtomicLong operations = new AtomicLong();
    private final AtomicLong errorCount = new AtomicLong();
    private final List<String> errors = new ArrayList<>();
    private final Set<Long> versionsObserved = ConcurrentHashMap.newKeySet();

    private LoadClient(Map<String, String> args) throws IOException {
        this.args = args;
        this.nodes = new ArrayList<>();
        if (args.containsKey("config")) {
            for (InstanceConfig instance : ClusterConfig.load(Path.of(args.get("config"))).instances()) {
                nodes.add(instance.nodeInfo());
            }
        } else {
            for (String hostPort : require("nodes").split(",")) {
                int colon = hostPort.lastIndexOf(':');
                nodes.add(NodeInfo.of(hostPort.substring(0, colon),
                        Integer.parseInt(hostPort.substring(colon + 1))));
            }
        }
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> args = new HashMap<>();
        for (String a : argv) {
            int eq = a.indexOf('=');
            if (eq <= 0) {
                System.err.println("Arguments must be name=value pairs, got '" + a + "' (see LoadClient javadoc)");
                System.exit(2);
            }
            args.put(a.substring(0, eq), a.substring(eq + 1));
        }
        LoadClient client = new LoadClient(args);

        if ("stdin".equals(args.get("gate"))) {
            System.out.println("READY");
            System.out.flush();
            BufferedReader stdin = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            if (!"GO".equals(stdin.readLine())) {
                System.out.println("ERROR did not receive GO from the coordinator");
                System.exit(3);
            }
        }

        client.run();
        System.out.printf("RESULT mode=%s ops=%d errors=%d versions=%d%n", args.get("mode"),
                client.operations.get(), client.errorCount.get(), client.versionsObserved.size());
        synchronized (client.errors) {
            client.errors.forEach(e -> System.out.println("ERROR " + e));
        }
        System.out.flush();
        System.exit(client.errorCount.get() == 0 ? 0 : 1);
    }

    private void run() throws InterruptedException {
        String mode = require("mode");
        int threads = mode.equals("counter-writer") ? 1 : intArg("threads");
        CountDownLatch startGate = new CountDownLatch(1);
        List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int thread = t;
            Runnable body = switch (mode) {
                case "unique" -> () -> runUnique(thread);
                case "shared" -> () -> runShared(thread);
                case "counter-writer" -> this::runCounterWriter;
                case "counter-reader" -> () -> runCounterReader(thread);
                default -> throw new IllegalArgumentException("unknown mode " + mode);
            };
            Thread worker = new Thread(() -> {
                try {
                    startGate.await();
                    body.run();
                } catch (Throwable e) {
                    error("thread " + thread + " crashed: " + e);
                }
            }, "client-" + mode + "-" + t);
            workers.add(worker);
            worker.start();
        }
        startGate.countDown(); // release all threads of this process at once
        for (Thread worker : workers) worker.join();
    }

    // --- Workloads ---

    private void runUnique(int thread) {
        int client = intArg("client");
        int ops = intArg("ops");
        for (int i = 0; i < ops; i++) {
            String key = WorkloadValues.uniqueKey(client, thread, i);
            String expected = WorkloadValues.uniqueValue(client, thread, i);
            try {
                wire.put(entry(client + thread + i), key, expected);
                // Read-your-writes through a different entry node than the one used for the write.
                String actual = wire.getString(entry(client + thread + i + 1), key);
                if (!expected.equals(actual)) error("read-after-write of " + key + " returned " + actual);
            } catch (Exception e) {
                error("op on " + key + " failed: " + e);
            }
            operations.incrementAndGet();
        }
        // Re-read everything this thread wrote, now that all other threads/processes have been writing concurrently.
        for (int i = 0; i < ops; i++) {
            String key = WorkloadValues.uniqueKey(client, thread, i);
            try {
                String actual = wire.getString(entry(client + thread + i + 2), key);
                if (!WorkloadValues.uniqueValue(client, thread, i).equals(actual)) {
                    error("final read of " + key + " returned " + actual);
                }
            } catch (Exception e) {
                error("final read of " + key + " failed: " + e);
            }
        }
    }

    private void runShared(int thread) {
        int client = intArg("client");
        int ops = intArg("ops");
        int keys = intArg("keys");
        int pad = intArg("pad");
        String writer = "c" + client + "t" + thread;
        Map<String, Long> highestSeenPerKeyAndWriter = new HashMap<>();
        Set<String> keysSeenWithValue = new HashSet<>();

        for (int seq = 0; seq < ops; seq++) {
            String writeKey = "shared-" + ((seq + thread + client) % keys);
            String readKey = "shared-" + ((seq * 7 + client + 3 * thread) % keys);
            try {
                wire.put(entry(client + thread + seq), writeKey, WorkloadValues.versioned(writer, seq, pad));

                String raw = wire.getString(entry(client + thread + seq + 1), readKey);
                if (raw == null) {
                    if (keysSeenWithValue.contains(readKey)) error(readKey + " disappeared after being written");
                } else {
                    keysSeenWithValue.add(readKey);
                    WorkloadValues.Version v = WorkloadValues.parseVersioned(raw);
                    // Writers write sequentially and each key has exactly one owner, so for a given writer the
                    // version this thread observes for a key must never go backwards.
                    Long previous = highestSeenPerKeyAndWriter.put(readKey + "@" + v.writer(), v.seq());
                    if (previous != null && v.seq() < previous) {
                        error("stale read of " + readKey + ": saw " + v + " after seq " + previous);
                        highestSeenPerKeyAndWriter.put(readKey + "@" + v.writer(), previous);
                    }
                }
            } catch (Exception e) {
                error("op " + seq + " (" + writeKey + "/" + readKey + ") failed: " + e);
            }
            operations.incrementAndGet();
        }
    }

    private void runCounterWriter() {
        int ops = intArg("ops");
        int pad = intArg("pad");
        String key = require("key");
        for (int seq = 1; seq <= ops; seq++) {
            try {
                wire.put(entry(seq), key, WorkloadValues.versioned("counter", seq, pad));
            } catch (Exception e) {
                error("write of version " + seq + " failed: " + e);
            }
            operations.incrementAndGet();
        }
    }

    private void runCounterReader(int thread) {
        String key = require("key");
        int client = intArg("client");
        long target = intArg("target");
        long deadline = System.currentTimeMillis() + intArg("timeoutMs");
        long last = -1;
        for (int read = 0; last < target; read++) {
            if (System.currentTimeMillis() > deadline) {
                error("thread " + thread + " never observed version " + target + " (last seen " + last + ")");
                return;
            }
            try {
                String raw = wire.getString(entry(client + thread + read), key);
                operations.incrementAndGet();
                if (raw == null) {
                    if (last >= 0) error("value disappeared after version " + last);
                    continue;
                }
                WorkloadValues.Version v = WorkloadValues.parseVersioned(raw);
                versionsObserved.add(v.seq());
                if (v.seq() < last) error("version went backwards: " + v.seq() + " after " + last);
                last = Math.max(last, v.seq());
            } catch (Exception e) {
                error("read failed: " + e);
            }
        }
    }

    // --- Helpers ---

    private NodeInfo entry(int i) {
        return nodes.get(Math.floorMod(i, nodes.size()));
    }

    private void error(String message) {
        errorCount.incrementAndGet();
        synchronized (errors) {
            if (errors.size() < MAX_REPORTED_ERRORS) errors.add(message);
        }
    }

    private String require(String name) {
        String v = args.get(name);
        if (v == null) throw new IllegalArgumentException("missing argument " + name + "=");
        return v;
    }

    private int intArg(String name) {
        return Integer.parseInt(require(name));
    }
}
