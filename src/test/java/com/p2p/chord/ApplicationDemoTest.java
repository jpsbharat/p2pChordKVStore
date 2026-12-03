package com.p2p.chord;

import com.p2p.chord.cluster.JavaProcess;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Runs the local demo ({@code java -jar ... } without {@code CHORD_POD_MODE}) in a separate JVM, exactly as a user
 * would, and checks that it prints the fetched value and shuts its three nodes down without any stack trace.
 */
class ApplicationDemoTest {
    private static final int[] DEMO_PORTS = {9001, 9002, 9003};

    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void demoRunsAndShutsDownCleanly(@TempDir Path tempDir) throws Exception {
        for (int port : DEMO_PORTS) {
            assumeTrue(isFree(port), "demo port " + port + " is in use; skipping");
        }
        for (int run = 1; run <= 3; run++) { // the old shutdown race fired on practically every run
            Path log = tempDir.resolve("demo-run-" + run + ".log");
            ProcessBuilder pb = new ProcessBuilder(JavaProcess.command(List.of(), Application.class, List.of()))
                    .redirectErrorStream(true)
                    .redirectOutput(log.toFile());
            pb.environment().remove("CHORD_POD_MODE");
            Process p = pb.start();
            boolean exited = p.waitFor(60, TimeUnit.SECONDS);
            if (!exited) p.destroyForcibly();
            String output = Files.readString(log, StandardCharsets.UTF_8);
            assertTrue(exited, "demo did not exit within 60s; output:\n" + output);

            String context = "run " + run + " output:\n" + output;
            assertEquals(0, p.exitValue(), context);
            assertTrue(output.contains("Fetched from Node 3: jpsbharat"), context);
            assertFalse(output.contains("Exception"), context);
        }
    }

    private static boolean isFree(int port) {
        try (ServerSocket s = new ServerSocket()) {
            s.setReuseAddress(true);
            s.bind(new InetSocketAddress(port));
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
