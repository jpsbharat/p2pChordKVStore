package com.p2p.chord;

import com.p2p.chord.cluster.ClusterConfig;
import com.p2p.chord.cluster.InstanceConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterConfigTest {
    private static final String MINIMAL = """
            cluster.instances=a, b ,c
            instance.a.address=127.0.0.1:9001
            instance.b.address=127.0.0.1:9002
            instance.b.http=0.0.0.0:8082
            instance.c.address=[::1]:9003
            instance.c.http=127.0.0.1:8083
            """;

    @Test
    void parsesInstancesInDeclaredOrderWithDefaults() {
        ClusterConfig config = ClusterConfig.parse(MINIMAL);

        assertEquals(List.of("a", "b", "c"), config.instances().stream().map(InstanceConfig::id).toList());
        assertEquals(new InstanceConfig("a", "127.0.0.1", 9001, null, 0), config.instance("a"));
        assertEquals(new InstanceConfig("c", "::1", 9003, "127.0.0.1", 8083), config.instance("c"));
        assertEquals("a", config.seed().id(), "seed defaults to the first instance");
        assertEquals(Path.of("logs"), config.logDir());
        assertEquals(List.of("-Xmx256m"), config.jvmOptions());
        assertEquals(Duration.ofSeconds(60), config.startupTimeout());
        assertEquals(Duration.ofSeconds(60), config.joinTimeout());
        assertNull(config.source());
    }

    @Test
    void httpGatewayIsOptionalAndAdvertisesTheNodeHostForWildcardBinds() {
        ClusterConfig config = ClusterConfig.parse(MINIMAL);
        assertFalse(config.instance("a").hasHttp());
        assertNull(config.instance("a").httpBaseUrl());
        assertEquals("http://127.0.0.1:8082", config.instance("b").httpBaseUrl());
        assertEquals("http://127.0.0.1:8083", config.instance("c").httpBaseUrl());
    }

    @Test
    void readsExplicitClusterSettings() {
        ClusterConfig config = ClusterConfig.parse(MINIMAL + """
                cluster.seed=b
                cluster.log.dir=/var/log/chord
                cluster.jvm.options= -Xmx64m   -Dfoo=bar
                cluster.startup.timeout.seconds=5
                cluster.join.timeout.seconds=7
                """);
        assertEquals("b", config.seed().id());
        assertEquals(Path.of("/var/log/chord"), config.logDir());
        assertEquals(List.of("-Xmx64m", "-Dfoo=bar"), config.jvmOptions());
        assertEquals(Duration.ofSeconds(5), config.startupTimeout());
        assertEquals(Duration.ofSeconds(7), config.joinTimeout());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            no instance list          | instance.a.address=127.0.0.1:1                                       | cluster.instances
            empty instance list       | cluster.instances=                                                   | cluster.instances
            invalid instance id       | cluster.instances=a b\\ninstance.a.address=127.0.0.1:1                | invalid instance id
            duplicate instance id     | cluster.instances=a,a\\ninstance.a.address=127.0.0.1:1                | listed twice
            missing address           | cluster.instances=a                                                  | missing 'instance.a.address
            address without port      | cluster.instances=a\\ninstance.a.address=localhost                    | must be host:port
            non-numeric port          | cluster.instances=a\\ninstance.a.address=localhost:http               | invalid port
            port out of range         | cluster.instances=a\\ninstance.a.address=localhost:70000              | port must be 1-65535
            empty host                | cluster.instances=a\\ninstance.a.address=:9001                        | must be host:port
            duplicate address         | cluster.instances=a,b\\ninstance.a.address=h:1\\ninstance.b.address=h:1 | already used
            http clashes with chord   | cluster.instances=a\\ninstance.a.address=h:1\\ninstance.a.http=h:1     | already used
            misspelled instance key   | cluster.instances=a\\ninstance.a.address=h:1\\ninstance.a.adress=h:2   | unknown key 'instance.a.adress'
            unlisted instance         | cluster.instances=a\\ninstance.a.address=h:1\\ninstance.b.address=h:2  | which is not listed
            unknown cluster key       | cluster.instances=a\\ninstance.a.address=h:1\\ncluster.sead=a          | unknown key 'cluster.sead'
            unknown top-level key     | cluster.instances=a\\ninstance.a.address=h:1\\nport=1                  | unknown key 'port'
            unknown seed              | cluster.instances=a\\ninstance.a.address=h:1\\ncluster.seed=z          | cluster.seed=z
            invalid timeout           | cluster.instances=a\\ninstance.a.address=h:1\\ncluster.join.timeout.seconds=-1 | positive number
            """)
    void rejectsInvalidConfigWithAClearMessage(String description, String config, String expectedMessagePart) {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> ClusterConfig.parse(config.replace("\\n", "\n")));
        assertTrue(e.getMessage().contains(expectedMessagePart),
                () -> description + ": message '" + e.getMessage() + "' should mention '" + expectedMessagePart + "'");
    }

    @Test
    void unknownInstanceIdIsRejected() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> ClusterConfig.parse(MINIMAL).instance("zzz"));
        assertTrue(e.getMessage().contains("[a, b, c]"), e.getMessage());
    }

    @Test
    void loadsFromFileAndRemembersItsAbsoluteLocation(@TempDir Path dir) throws Exception {
        Path file = Files.writeString(dir.resolve("c.properties"), MINIMAL);
        ClusterConfig config = ClusterConfig.load(file);
        assertEquals(file.toAbsolutePath().normalize(), config.source());
        assertEquals(3, config.instances().size());

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> ClusterConfig.load(dir.resolve("missing.properties")));
        assertTrue(e.getMessage().contains("not found"), e.getMessage());
    }

    @Test
    void shippedSampleConfigIsValid() throws Exception {
        Path sample = Path.of(System.getProperty("basedir", "."), "config", "cluster.properties");
        ClusterConfig config = ClusterConfig.load(sample);
        assertEquals(List.of("node1", "node2", "node3"), config.instances().stream().map(InstanceConfig::id).toList());
        assertTrue(config.instances().stream().allMatch(InstanceConfig::hasHttp), "every sample instance has HTTP");
    }
}
