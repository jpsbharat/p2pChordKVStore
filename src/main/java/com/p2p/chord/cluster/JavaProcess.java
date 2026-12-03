package com.p2p.chord.cluster;

import com.p2p.chord.Application;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.ArrayList;
import java.util.List;

/** Builds command lines for child JVMs that run this project's classes (cluster instances, load clients). */
public final class JavaProcess {
    private JavaProcess() {
    }

    /**
     * {@code <current java> <jvmOptions> -cp <this project's jar or classes dir> <mainClass> <args>}. The child uses
     * the same JDK and the same code as the current process, whether it runs from the packaged jar or from
     * {@code target/classes}.
     */
    public static List<String> command(List<String> jvmOptions, Class<?> mainClass, List<String> args) {
        List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        cmd.addAll(jvmOptions);
        cmd.add("-cp");
        cmd.add(codeLocation().toString());
        cmd.add(mainClass.getName());
        cmd.addAll(args);
        return cmd;
    }

    /** The jar file or classes directory this project's code was loaded from. */
    public static Path codeLocation() {
        CodeSource source = Application.class.getProtectionDomain().getCodeSource();
        if (source == null) throw new IllegalStateException("Cannot determine the location of the application code");
        try {
            return Path.of(source.getLocation().toURI());
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }
}
