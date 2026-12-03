package com.p2p.chord.tools;

import com.p2p.chord.cluster.JavaProcess;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Runs several {@link LoadClient} JVMs <em>simultaneously</em>: launches them all, waits until every one of them
 * reports {@code READY}, releases them together with {@code GO}, and collects their exit codes and output.
 */
public final class LoadClientRunner {
    private static final Duration READY_TIMEOUT = Duration.ofSeconds(30);
    private static final List<String> CLIENT_JVM_OPTIONS = List.of("-Xmx128m");

    private final Path logDir;

    /** @param logDir where each client's command line and output is written ({@code <run>-client-<n>.log}) */
    public LoadClientRunner(Path logDir) {
        this.logDir = logDir;
    }

    /** Outcome of one client process. */
    public record ClientResult(String name, int exitCode, List<String> output) {
        public boolean succeeded() {
            return exitCode == 0;
        }

        /** A numeric {@code name=value} field of the client's {@code RESULT} line. */
        public long resultField(String field) {
            for (String line : output) {
                if (!line.startsWith("RESULT ")) continue;
                for (String token : line.split(" ")) {
                    if (token.startsWith(field + "=")) return Long.parseLong(token.substring(field.length() + 1));
                }
            }
            throw new IllegalStateException(name + " reported no RESULT " + field + "=:\n" + this);
        }

        @Override
        public String toString() {
            return name + " (exit " + exitCode + "):\n    " + String.join("\n    ", output);
        }
    }

    /**
     * @param runName    label used in result names and log file names
     * @param clientArgs one {@link LoadClient} argument list per client process
     * @param timeout    how long the released clients may run before they are killed (reported as exit code -1)
     */
    public List<ClientResult> runSimultaneously(String runName, List<List<String>> clientArgs, Duration timeout)
            throws IOException, InterruptedException {
        Files.createDirectories(logDir);
        List<Process> processes = new ArrayList<>();
        List<List<String>> outputs = new ArrayList<>();
        List<Thread> pumps = new ArrayList<>();
        CountDownLatch ready = new CountDownLatch(clientArgs.size());
        try {
            for (int i = 0; i < clientArgs.size(); i++) {
                List<String> args = new ArrayList<>(clientArgs.get(i));
                args.add("gate=stdin");
                Process p = new ProcessBuilder(JavaProcess.command(CLIENT_JVM_OPTIONS, LoadClient.class, args))
                        .redirectErrorStream(true)
                        .start();
                List<String> output = Collections.synchronizedList(new ArrayList<>());
                Thread pump = new Thread(() -> pumpOutput(p, output, ready), "load-client-output-" + i);
                pump.setDaemon(true);
                pump.start();
                processes.add(p);
                outputs.add(output);
                pumps.add(pump);
            }

            if (!ready.await(READY_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                throw new IllegalStateException("Not all load clients became READY within " + READY_TIMEOUT + ": "
                        + outputs);
            }
            for (Process p : processes) { // start gate: release every client process at (nearly) the same instant
                OutputStream stdin = p.getOutputStream();
                stdin.write("GO\n".getBytes(StandardCharsets.UTF_8));
                stdin.flush();
            }

            long deadline = System.nanoTime() + timeout.toNanos();
            List<ClientResult> results = new ArrayList<>();
            for (int i = 0; i < processes.size(); i++) {
                Process p = processes.get(i);
                boolean exited = p.waitFor(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (!exited) {
                    p.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
                    outputs.get(i).add("TIMEOUT: client did not finish within " + timeout + " and was killed");
                }
                pumps.get(i).join(5_000);
                ClientResult result = new ClientResult(runName + "/client-" + i + " (pid " + p.pid() + ")",
                        exited ? p.exitValue() : -1, List.copyOf(outputs.get(i)));
                Files.writeString(logDir.resolve(runName + "-client-" + i + ".log"),
                        String.join(" ", clientArgs.get(i)) + "\n" + result + "\n");
                results.add(result);
            }
            return results;
        } finally {
            processes.forEach(Process::destroyForcibly);
        }
    }

    private static void pumpOutput(Process p, List<String> output, CountDownLatch ready) {
        boolean signalled = false;
        try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                output.add(line);
                if (!signalled && line.equals("READY")) {
                    ready.countDown();
                    signalled = true;
                }
            }
        } catch (IOException e) {
            output.add("<output pump failed: " + e + ">");
        } finally {
            if (!signalled) ready.countDown(); // died before READY; its exit code / output will explain why
        }
    }
}
