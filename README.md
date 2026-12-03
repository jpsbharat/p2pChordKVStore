# p2pChordKVStore

This is a peer-to-peer (P2P) key-value storage engine built from scratch using pure Java NIO and the Chord DHT protocol.
It separates low-level binary socket networking from consistent hashing math, giving you a lightweight, production-style
base without heavy external networking frameworks like Netty or gRPC.

## Architectural Overview

The system is organized into three core layers:
- Transport & Framing (com.p2p.chord.net): A custom binary wire protocol running over raw TCP sockets via a non-blocking Selector event loop and a multi-threaded worker pool.
- Ring Math & Identity (ChordId, NodeInfo): 32-bit unsigned circular identifier space (0 to 2³²-1) powered by SHA-1 hashing and modular wrap-around interval checks.
- Distributed Consensus & Storage (ChordNode): Stateful ring management (successor, predecessor, and a 32-entry fingerTable), periodic background stabilization threads, and a local ConcurrentHashMap storage engine.

Around the core, the project also provides:
- Cluster Mode (com.p2p.chord.cluster): Starts the instances described in a config file, each in its own JVM process, via `bin/chord.sh` / `bin\chord.cmd`.
- HTTP Gateway (com.p2p.chord.http): A URL on every instance, `GET /kv/{key}`, that returns the value of a key as a string.
- Client & Tools (com.p2p.chord.client, com.p2p.chord.tools): An external wire-protocol client and a multi-process load/consistency-check client.

## Quick Start: Cluster Mode

    mvn package                                     # build target/p2pChordKVStore-1.0-SNAPSHOT.jar (runs the tests)

    bin/chord.sh  config/cluster.properties         # Linux / macOS
    bin\chord.cmd config\cluster.properties         # Windows

This starts the three instances of [config/cluster.properties](config/cluster.properties), each in its own JVM, and waits for them to form a ring:

    [cluster] config /.../config/cluster.properties: 3 instance(s), seed node1
    [cluster] started node1 pid=17719 chord=127.0.0.1:9001 http=http://127.0.0.1:8081 log=/.../logs/node1.log
    [cluster] started node2 pid=17747 chord=127.0.0.1:9002 http=http://127.0.0.1:8082 log=/.../logs/node2.log
    [cluster] started node3 pid=17749 chord=127.0.0.1:9003 http=http://127.0.0.1:8083 log=/.../logs/node3.log
    [cluster] READY: 3 instance(s) form a stable ring. Press Ctrl+C to stop.
    [cluster]   node1      GET http://127.0.0.1:8081/kv/{key}
    [cluster]   node2      GET http://127.0.0.1:8082/kv/{key}
    [cluster]   node3      GET http://127.0.0.1:8083/kv/{key}

Store a value through any instance and read it through any instance:

    curl -X PUT --data 'jpsbharat' http://127.0.0.1:8081/kv/user:01     # -> 204 No Content
    curl http://127.0.0.1:8083/kv/user:01                                # -> jpsbharat
    curl -i http://127.0.0.1:8082/kv/unknown                             # -> 404 Not Found

Ctrl+C (or SIGTERM) stops the cluster: every instance JVM shuts down cleanly and releases its ports.

## Configuration File

A cluster is described by a Java properties file. All instance-level settings are `host:port` pairs:

    cluster.instances=node1,node2,node3          # required: instance ids, in start order
    cluster.seed=node1                           # optional: instance that starts the ring (default: first)

    instance.node1.address=127.0.0.1:9001        # required: Chord address of the instance (host:port)
    instance.node1.http=127.0.0.1:8081           # optional: HTTP gateway address (host:port)
    instance.node2.address=127.0.0.1:9002
    instance.node2.http=127.0.0.1:8082
    ...

    cluster.log.dir=logs                         # optional: per-instance logs <id>.log (relative to the current dir)
    cluster.jvm.options=-Xmx256m                 # optional: JVM options of every instance JVM
    cluster.startup.timeout.seconds=60           # optional: wait this long for a stable ring before reporting READY
    cluster.join.timeout.seconds=60              # optional: how long an instance waits for the seed to be reachable

- The `address` host is advertised to the other instances and hashed into the instance's ring id. It must therefore be reachable from the other instances. The Chord listener itself binds to all interfaces.
- The `http` host is the bind address of the gateway. With `0.0.0.0`, the printed URL uses the instance's `address` host.
- The file is validated strictly. Unknown or misspelled keys, instances that are configured but not listed, duplicate addresses, bad ports and an unknown seed are all reported with a clear error (exit code 2) before anything starts.

## Start Scripts

    bin/chord.sh  <config-file> [instance-id]        (Linux / macOS, POSIX sh)
    bin\chord.cmd <config-file> [instance-id]        (Windows)

| Invocation | What it does |
|---|---|
| `chord <config>` | **Cluster mode.** Starts every instance of the config whose host is an address of this machine, each in its own JVM (seed first, then the others in parallel). Waits for a stable ring, prints `READY` with the URLs, and supervises the instances. Ctrl+C stops them all. Instances on other hosts are skipped with a hint; the ring becomes READY once they are started on their machines. |
| `chord <config> <instance-id>` | **Single instance** in the current JVM, e.g. one per machine of a multi-host cluster. Non-seed instances wait for the seed, so instances can be started in any order. |
| `chord --help` | Usage. |

The scripts run `target/p2pChordKVStore-*.jar`, or `target/classes` if no jar has been built yet. Environment variables: `JAVA_HOME` (JDK/JRE 17+, default `java` on the PATH), `JAVA_OPTS` (extra options for the launched JVM) and `CHORD_CLASSPATH` (run a different jar or classes directory). Both scripts call the same Java entry points, which can also be used directly:

    java -jar target/p2pChordKVStore-1.0-SNAPSHOT.jar cluster --config config/cluster.properties
    java -jar target/p2pChordKVStore-1.0-SNAPSHOT.jar node --config config/cluster.properties --id node2

Multi-host example: give every instance its machine's real host name or IP in `instance.<id>.address`, copy the same config file to every machine, and run `bin/chord.sh cluster.properties <id>` there. Alternatively, run `bin/chord.sh cluster.properties` on each machine to start all instances that belong to that machine.

## HTTP API

Every instance with an `instance.<id>.http` address serves:

| Request | Response |
|---|---|
| `GET /kv/{key}` | `200` and the value as `text/plain; charset=UTF-8`, or `404` if the key does not exist |
| `PUT /kv/{key}` (or `POST`), body = value | `204`: value stored (UTF-8 string, 1 byte to 60 KiB) |
| `GET /health` | `200` and JSON with the instance's address, ring id, successor and predecessor |

- The key is the URL path after `/kv/`, percent-decoded. For example, `/kv/user%3A01` and `/kv/user:01` are both key `user:01`, and `/kv/a/b` is key `a/b`.
- Requests are routed through the ring, so any instance's URL serves every key, wherever it is stored.
- Errors: `400` empty key or empty value (the wire protocol cannot distinguish an empty value from a missing one), `413` value over 60 KiB (a Chord frame must fit a node's 64 KiB read buffer), `405` other methods, `503` ring unreachable.

## Package-by-Package Breakdown

                    p2pChordKVStore/
                    ├── pom.xml
                    ├── bin/
                    │   ├── chord.sh                    (start script, Linux/macOS)
                    │   └── chord.cmd                   (start script, Windows)
                    ├── config/
                    │   └── cluster.properties          (sample 3-instance cluster)
                    └── src/
                    ├── main/java/com/p2p/chord/
                    │   ├── Application.java            (entry point: cluster / node / demo / pod mode)
                    │   ├── net/
                    │   │   ├── Frame.java
                    │   │   ├── MessageType.java
                    │   │   ├── NioClient.java
                    │   │   └── NioServer.java
                    │   ├── ring/
                    │   │   ├── ChordId.java
                    │   │   ├── ChordNode.java
                    │   │   └── NodeInfo.java
                    │   ├── client/
                    │   │   └── ChordClient.java        (external wire-protocol client)
                    │   ├── cluster/
                    │   │   ├── ClusterConfig.java      (config file parsing + validation)
                    │   │   ├── InstanceConfig.java     (one instance: host:port, http host:port)
                    │   │   ├── ClusterLauncher.java    (cluster mode: one JVM per local instance, supervision)
                    │   │   ├── NodeRunner.java         (runs one instance: ChordNode + HTTP gateway)
                    │   │   ├── RingInspector.java      (checks that nodes form a correct ring)
                    │   │   └── JavaProcess.java        (command lines for child JVMs)
                    │   ├── http/
                    │   │   └── HttpGateway.java        (GET/PUT /kv/{key}, GET /health)
                    │   └── tools/
                    │       ├── LoadClient.java         (multi-threaded load + consistency-check client process)
                    │       ├── LoadClientRunner.java   (starts many LoadClient JVMs simultaneously)
                    │       └── WorkloadValues.java     (self-validating key/value formats)
                    └── test/java/com/p2p/chord/        (JUnit test classes only)
                        ├── ChordRingTest.java
                        ├── NioServerShutdownTest.java
                        ├── NioClientTest.java
                        ├── ApplicationDemoTest.java
                        ├── ClusterConfigTest.java
                        ├── HttpGatewayTest.java
                        ├── ClusterModeScriptTest.java
                        └── DistributedConcurrentAccessTest.java


## Detailed File-by-File Breakdown

### Transport Layer (com.p2p.chord.net)

- MessageType.java: Defines 7 single-byte RPC opcodes (PING, FIND_SUCCESSOR, GET_PREDECESSOR, NOTIFY, PUT, GET, RESPONSE) for compact wire headers.
- Frame.java: Wraps every message in a 14-byte header (`[1B Magic 0xC3][1B Type][8B CorrelationId][4B Length]`) + variable payload. This guarantees clean message boundaries over streaming TCP connections.
- NioServer.java: Runs a dedicated Selector thread to accept sockets and buffer incoming bytes per connection without blocking. Complete frames are dispatched to an elastic (cached) ExecutorService worker pool, and outbound responses are synchronized per SocketChannel.
  - Why the pool is elastic: a FIND_SUCCESSOR handler may forward the lookup to another node and block until it answers. With a small fixed pool (previously 4 threads), concurrent lookups could occupy every worker on every node while each waited on another node's equally exhausted pool, deadlocking the whole ring. Every forwarding hop moves strictly closer to the target id, so forwarding chains are finite and an elastic pool always makes progress. Idle workers expire after 60 s.
  - Shutdown (close()): the selector thread exclusively owns the selector. close() only flips the running flag, wakes the selector and waits (up to 5 s) for the event loop to exit. The loop then closes the listening socket, all accepted connections and the selector, and stops the workers. close() is idempotent, also works on a server that was never started, and a closed server cannot be restarted. Previously close() closed the selector from the caller's thread while the loop was still using it, so the `chord-nio-selector` thread died with `ClosedSelectorException` on practically every shutdown.
- NioClient.java: Opens outbound SocketChannel connections to target peers, writes encoded Frame packets, and reads back length-prefixed responses. Responses with a wrong magic byte, an unknown message type or an impossible length are reported as `IOException`. This covers the case where a configured address points at something that is not a Chord node, such as an HTTP server, so the caller sees "unreachable" instead of crashing.

### Chord Ring & DHT Layer (com.p2p.chord.ring)

- ChordId.java: Maps arbitrary strings to a 32-bit unsigned integer space (stored safely in a Java long). Implements half-open interval math (start, end] that handles wrap-around past 2³²-1 back to 0.
- NodeInfo.java: Represents a peer (ChordId, host, port) and provides compact binary serialization (toBytes() / fromBytes()) so node pointers can be passed inside RPC payloads.
- ChordNode.java: The core brain of each peer:
  - Routing (findSuccessor): Checks if a target ID falls between itself and its immediate successor. If not, scans its 32-entry fingerTable in reverse to jump halfway across the ring per hop (\(O(\log N)\) lookup complexity). If no finger precedes the target, the successor is used as the next hop (it is finger[1] in the Chord paper). Fingers are only filled in gradually, so right after a join they still point at the node itself. Without this fallback, a node would wrongly name its own successor as the owner of keys that lie further around the ring.
  - Key-Value Storage (put / get): Hashes the key, locates the owning node via findSuccessor, and either reads/writes locally in ConcurrentHashMap or forwards the RPC directly to the owner.
  - Self-Healing Background Loops (ScheduledExecutorService):
  - stabilize() (every 1s): Queries the successor for its predecessor to detect newly joined nodes and sends NOTIFY messages to stitch the ring together. A node that is still its own successor (the seed, before anyone joined) consults its own predecessor instead, which is how the seed adopts its first successor. Previously the seed skipped stabilization entirely in that state, so the ring never closed.
  - fixFingers() (every 500ms): Refreshes one finger table slot per tick (self.id + 2^i) so long-distance shortcuts stay accurate as nodes join or leave.
  - checkPredecessor() (every 2s): Pings the immediate predecessor and clears the pointer if the node has crashed.

### Client, Cluster, HTTP & Tools

- client/ChordClient.java: An external (non-member) client. It asks any node for a key's owner (FIND_SUCCESSOR) and then sends PUT/GET directly to the owner, the same routing as `ChordNode.put/get`. It can also ping nodes and read their successor and predecessor.
- cluster/ClusterConfig.java, InstanceConfig.java: Load and validate the config file described above.
- cluster/ClusterLauncher.java: Cluster mode. Starts one JVM per local instance (`Application node --config <file> --id <id>`), with output going to `<log dir>/<id>.log`. It starts the seed first and checks each instance with a PING, failing fast with the instance's log if a JVM dies. It waits for a stable ring, reports instances that exit unexpectedly, and on close sends SIGTERM to every instance (and kills any that are still running after 10 s).
- cluster/NodeRunner.java: Runs one instance. It waits for the seed to be reachable, starts the ChordNode, then starts the HTTP gateway if one is configured. Port conflicts are reported with the instance and port.
- cluster/RingInspector.java: Checks from the outside that a set of nodes forms a correct ring, meaning every successor and predecessor pointer references the true neighbour. Used by cluster mode and by the tests.
- http/HttpGateway.java: The HTTP API above, built on the JDK's `com.sun.net.httpserver` (no extra dependencies).
- tools/LoadClient.java, LoadClientRunner.java, WorkloadValues.java: A load and consistency-check client that runs as its own process, plus a runner that starts many such processes at the same instant. These are used by the distributed tests, and can also be run against a live cluster:

      java -cp target/p2pChordKVStore-1.0-SNAPSHOT.jar com.p2p.chord.tools.LoadClient \
           mode=unique client=0 threads=4 ops=25 config=config/cluster.properties

### Application Entry

- Application.java commands:
  - `cluster --config <file>` / `node --config <file> --id <id>`: cluster mode / single instance (see Start Scripts).
  - `help`: usage.
  - No command: the local demo or pod mode, exactly as before. Arguments that are not a command, such as the `9001` in `java -jar ... 9001`, are ignored.
  - Local demo (default): Launches a 3-node cluster (9001, 9002, 9003) in-process, joins nodes 2 and 3 to seed node 1, waits 2.5 seconds for the stabilization loops to converge the ring, writes "user:01" -> "jpsbharat" through Node 1, reads it back through Node 3, prints `Fetched from Node 3: jpsbharat`, shuts all three nodes down cleanly and exits with status 0.
  - Pod mode (`CHORD_POD_MODE=true`, used by the Dockerfile / compose / Kubernetes): Runs a single long-lived node configured through `CHORD_HOST`, `CHORD_PORT` (default 9001) and, for non-seed nodes, `CHORD_BOOTSTRAP_HOST` / `CHORD_BOOTSTRAP_PORT`. Optionally, `CHORD_HTTP_PORT` (and `CHORD_HTTP_HOST`, default `0.0.0.0`) enables the HTTP gateway. Joining nodes wait up to 60 s for the bootstrap node, and SIGTERM shuts the node down cleanly.

Commands to build, test and run:

    mvn clean test                                                   # runs all tests (~1.5 min, see below)
    mvn package                                                      # tests + target/p2pChordKVStore-1.0-SNAPSHOT.jar
    bin/chord.sh config/cluster.properties                           # cluster mode (bin\chord.cmd on Windows)
    java -jar target/p2pChordKVStore-1.0-SNAPSHOT.jar 9001           # local 3-node demo
    mvn exec:java -Dexec.mainClass=com.p2p.chord.Application         # same demo, without packaging

## Tests

`src/test` contains only JUnit test classes. `mvn clean test` runs eight test classes (55 tests):

| Test class | Kind | What it verifies |
|---|---|---|
| ChordRingTest | unit | Half-open interval arithmetic with wrap-around across the 0 boundary. |
| NioServerShutdownTest | unit | close() never crashes the selector thread (50 start/traffic/close cycles with an uncaught-exception handler installed), returns only after the event loop has exited, closes accepted connections, releases the port, and is idempotent (also without start()). |
| NioClientTest | unit | Responses from a non-Chord server (an HTTP reply, an unknown message type, a negative length) become `IOException`s, and RingInspector reports such an endpoint as unreachable instead of failing. |
| ClusterConfigTest | unit | Config parsing: instance order, defaults, explicit settings, IPv6 and wildcard HTTP addresses, loading from a file, and that the shipped `config/cluster.properties` is valid. Also 17 invalid configs, each rejected with a message naming the problem. |
| HttpGatewayTest | integration | In-process 3-node ring with a gateway per node. A value written through one URL is returned by every URL and stored on the key's owner node. Covers keys with special characters (`:`, spaces, `/`, `%`, `?`, `#`, Unicode), overwrites, POST, 404/400/413/405, the largest allowed value, `/health`, and 8 concurrent HTTP clients spread over the 3 gateways. |
| ClusterModeScriptTest | process | Runs the real `bin/chord.sh` (`bin\chord.cmd` on Windows). Cluster mode starts 3 instance JVMs and serves the URL, and SIGTERM stops every instance and frees its ports. Single-instance mode works with one invocation per instance, in any start order. Argument and config errors exit with code 2 and a clear message. |
| ApplicationDemoTest | process | Runs the local demo in a separate JVM three times. Each run must print `Fetched from Node 3: jpsbharat`, exit with 0, and print no exception. Skipped if ports 9001-9003 are in use. |
| DistributedConcurrentAccessTest | multi-process | Distributed, simultaneous access; see below. |

### Code coverage

    mvn clean test -Pcoverage        # report: target/site/jacoco/index.html (also jacoco.xml / jacoco.csv)

The opt-in `coverage` profile (JaCoCo 0.8.12) does not change the normal build. Much of the code runs only in the JVMs that the tests start: cluster nodes, load clients, the demo, and the JVMs launched by the start scripts. The profile therefore hands the JaCoCo agent to the test JVM through `JAVA_TOOL_OPTIONS`, which every child JVM inherits, and all of them append to one `target/jacoco.exec`. Each JVM prints `Picked up JAVA_TOOL_OPTIONS: ...` at startup; this is expected. If only the test JVM were instrumented, line coverage would read about 62% instead of about 83%, with Application, NodeRunner and LoadClient at 0%.

JaCoCo cannot mark a line as covered when the call on it never returns. Examples are `System.exit(...)`, the supervisor's final wait in cluster mode, and code running in shutdown hooks. A few lines that the tests do execute therefore show as missed.

### Distributed & concurrent access tests

DistributedConcurrentAccessTest writes a 4-instance config on free ports and starts it in **cluster mode** (`ClusterLauncher`, the same code that `bin/chord.sh` runs), so **every node is a separate JVM process**. One test checks this explicitly: the test JVM and the 4 node JVMs are 5 distinct processes. The test waits until every node's successor and predecessor pointers are correct. It then starts **several client JVM processes** (`tools.LoadClient`, run by `tools.LoadClientRunner`), each running several threads. Client processes first report `READY`, then all are released by a `GO` start signal at the same moment, so their workloads really overlap. The clients are external, non-member clients (`client.ChordClient`). They ask any node to resolve a key's owner (FIND_SUCCESSOR) and then PUT/GET directly on that owner, the same routing that `ChordNode.put/get` uses. After the clients exit, the test JVM (yet another process) verifies the resulting state through every node.

| Scenario | Load | Checks |
|---|---|---|
| Routing agreement | 100 keys, asked through each of the 4 nodes | Every node resolves every key to the same owner: the first node clockwise from the key's hash. |
| Disjoint writers | 4 client processes x 4 threads x 25 keys | Each write is read back at once through a different entry node, and re-read after all clients finish. Then every key must exist on exactly its owner node and on no other node, and the keys must be spread over several nodes. |
| Contention on shared keys | 4 processes x 3 threads x 60 writes + 60 reads on 5 shared keys | Values carry writer id, sequence number, padding and CRC32. No read may be torn or corrupted, and no reader may see a writer's older version after a newer one. In the end, all nodes return the same valid last-written value. |
| Readers concurrent with a writer | 1 writer process (300 sequential versions of one key, 8 KiB values) + 3 reader processes x 2 threads | Readers must see monotonically increasing, untorn versions until they reach the final one, and must see intermediate versions (proof that the processes really overlapped). All nodes return the final version. |

Notes:
- The distributed tests take about 25-35 s, and the whole suite about 1.5 minutes.
- Process output (node logs and each client's output) is written to `target/distributed-test-logs/`.
- The tests caught two routing bugs and a deadlock in ChordNode/NioServer, all now fixed (see the NioServer.java and ChordNode.java sections above). With any of these fixes reverted, DistributedConcurrentAccessTest fails: the ring never stabilizes, lookups return the wrong owner, or client processes hang until they are killed.
- Node and client processes are stopped when the tests finish. Node JVMs are also stopped by a shutdown hook if the test JVM exits early.


## End-to-End Request Lifecycle (Example: node1.put("user:01", "jpsbharat"))

- Hash: node1 hashes "user:01" into a 32-bit ChordId.
- Route: node1 calls findSuccessor(keyId), hopping across finger table pointers via FIND_SUCCESSOR RPCs until it finds the node whose interval (predecessor.id, node.id] owns that hash.
- Store: node1 sends a PUT frame (`[4B keyLen][key][value]`) directly to the owner node, which writes the entry into its local ConcurrentHashMap.
- Retrieve: When node3.get("user:01") runs, it independently resolves the exact same owner node via findSuccessor and fetches the bytes with a GET RPC.


## Build & Runtime Characteristics

- Build System: Standard Maven 3.8+ layout (pom.xml) configured with maven-compiler-plugin (Java 17),
  maven-surefire-plugin (JUnit 5), and maven-jar-plugin (executable manifest pointing to com.p2p.chord.Application).
- Zero Runtime Dependencies: Uses only JDK APIs (java.nio, java.security, java.util.concurrent, and the JDK's built-in
  `jdk.httpserver` module for the HTTP gateway), producing a small JAR file (~70 KB) with fast startup times.
- Concurrency Model: Separates network I/O readiness (Selector thread) from request processing (elastic ExecutorService
  worker pool), synchronizing outbound socket writes per channel to prevent interleaved frames.

## Current Production Gaps (Next Steps to Harden)
While fully functional for local clusters and learning, moving toward production fault tolerance requires:
- Key Handoff on Join: Moving existing keys from a successor to a newly joined node when notifyPeer() updates a predecessor.
- Successor Lists & Replication: Storing keys on the top r successors so data survives sudden node crashes.
- Persistent Connection Pooling: Replacing per-request socket creation in NioClient with a shared Selector and cached SocketChannel connections.
  Every RPC currently opens a new TCP connection (a few ms per call on localhost).
- RPC Timeouts: NioClient reads have no timeout, so a peer that hangs (without closing its socket) blocks the caller indefinitely.
- Bounded Concurrency: the elastic worker pool removes the routing deadlock but does not cap threads under extreme load. A production
  version would use iterative (client-driven) lookups or asynchronous forwarding, plus admission control.
- HTTP Gateway Security: the gateway has no authentication and no TLS. Bind it to a trusted interface (the sample config uses 127.0.0.1).
- Supervision: cluster mode reports instances that die but does not restart them.
- Node Identity in Containers: a node's ChordId is hashed from `CHORD_HOST:CHORD_PORT`, and that address is what it advertises to peers.
  compose.yaml and k8s/chord.yaml set `CHORD_HOST=0.0.0.0` and `CHORD_PORT=9001` on every node, so all nodes get the same id and
  advertise an address that peers cannot reach. Each node needs its own routable host name, such as the pod DNS name, plus a separate bind address.


