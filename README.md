# p2pChordKVStore

This is a peer-to-peer (P2P) key-value storage engine built from scratch using pure Java NIO and the Chord DHT protocol.
It separates low-level binary socket networking from consistent hashing math, giving you a lightweight, production-style
base without heavy external networking frameworks like Netty or gRPC.

## Architectural Overview

The system is organized into three cohesive layers:
- Transport & Framing (com.p2p.chord.net): A custom binary wire protocol running over raw TCP sockets via a non-blocking Selector event loop and a multi-threaded worker pool.
- Ring Math & Identity (ChordId, NodeInfo): 32-bit unsigned circular identifier space (0 to 2³²-1) powered by SHA-1 hashing and modular wrap-around interval checks.
- Distributed Consensus & Storage (ChordNode): Stateful ring management (successor, predecessor, and a 32-entry fingerTable), periodic background stabilization threads, and a local ConcurrentHashMap storage engine.

## Package-by-Package Breakdown

                    p2pChordKVStore/
                    ├── pom.xml
                    └── src/
                    ├── main/java/com/p2p/chord/
                    │   ├── Application.java
                    │   ├── net/
                    │   │   ├── Frame.java
                    │   │   ├── MessageType.java
                    │   │   ├── NioClient.java
                    │   │   └── NioServer.java
                    │   └── ring/
                    │       ├── ChordId.java
                    │       ├── ChordNode.java
                    │       └── NodeInfo.java
                    └── test/java/com/p2p/chord/
                    └── ChordRingTest.java


## Detailed File-by-File Breakdown

### Transport Layer (com.p2p.chord.net)

- MessageType.java: Defines 7 single-byte RPC opcodes (PING, FIND_SUCCESSOR, GET_PREDECESSOR, NOTIFY, PUT, GET, RESPONSE) for compact wire headers.
- Frame.java: Wraps every message in a 14-byte header (`[1B Magic 0x43][1B Type][8B CorrelationId][4B Length]`) + variable payload. This guarantees clean message boundaries over streaming TCP connections.
- NioServer.java: Runs a dedicated Selector thread to accept sockets and buffer incoming bytes per connection without blocking. Complete frames are dispatched to a 4-thread ExecutorService pool, and outbound responses are synchronized per SocketChannel.
- NioClient.java: Opens outbound SocketChannel connections to target peers, writes encoded Frame packets, and reads back length-prefixed responses.

### Chord Ring & DHT Layer (com.p2p.chord.ring)

- ChordId.java: Maps arbitrary strings to a 32-bit unsigned integer space (stored safely in a Java long). Implements half-open interval math (start, end] that handles wrap-around past 2³²-1 back to 0.
- NodeInfo.java: Represents a peer (ChordId, host, port) and provides compact binary serialization (toBytes() / fromBytes()) so node pointers can be passed inside RPC payloads.
- ChordNode.java: The core brain of each peer:
  - Routing (findSuccessor): Checks if a target ID falls between itself and its immediate successor. If not, scans its 32-entry fingerTable in reverse to jump halfway across the ring per hop (\(O(\log N)\) lookup complexity).
  - Key-Value Storage (put / get): Hashes the key, locates the owning node via findSuccessor, and either reads/writes locally in ConcurrentHashMap or forwards the RPC directly to the owner.
  - Self-Healing Background Loops (ScheduledExecutorService):
  - stabilize() (every 1s): Queries the successor for its predecessor to detect newly joined nodes and sends NOTIFY messages to stitch the ring together.
  - fixFingers() (every 500ms): Refreshes one finger table slot per tick (self.id + 2^i) so long-distance shortcuts stay accurate as nodes join or leave.
  - checkPredecessor() (every 2s): Pings the immediate predecessor and clears the pointer if the node has crashed.

### Application Entry & Tests

- Main.java: Launches a 3-node cluster (9001, 9002, 9003) in-process, joins nodes 2 and 3 to seed node 1, waits 2.5 seconds for the stabilization loops to converge the ring, writes "user:42" -> "alice" through Node 1, and reads it back through Node 3.
- ChordRingTest.java: JUnit 5 test suite validating wrap-around interval arithmetic across the 0 boundary.


## End-to-End Request Lifecycle (Example: node1.put("user:01", "jpsbharat"))

- Hash: node1 hashes "user:01" into a 32-bit ChordId.
- Route: node1 calls findSuccessor(keyId), hopping across finger table pointers via FIND_SUCCESSOR RPCs until it finds the node whose interval (predecessor.id, node.id] owns that hash.
- Store: node1 sends a PUT frame (`[4B keyLen][key][value]`) directly to the owner node, which writes the entry into its local ConcurrentHashMap.
- Retrieve: When node3.get("user:01") runs, it independently resolves the exact same owner node via findSuccessor and fetches the bytes with a GET RPC.


## Build & Runtime Characteristics

- Build System: Standard Maven 3.8+ layout (pom.xml) configured with maven-compiler-plugin (Java 17),
  maven-surefire-plugin (JUnit 5), and maven-jar-plugin (executable manifest pointing to Main).
- Zero Runtime Dependencies: Uses only standard java.nio, java.security, and java.util.concurrent APIs, producing a tiny
  JAR file (~10–15 KB) with fast startup times.
- Concurrency Model: Separates network I/O readiness (Selector thread) from request processing (ExecutorService worker
  threads), synchronizing outbound socket writes per channel to prevent interleaved frames.

## Current Production Gaps (Next Steps to Harden)
While fully functional for local clusters and learning, moving toward production fault tolerance requires:
- Key Handoff on Join: Moving existing keys from a successor to a newly joined node when notifyPeer() updates a predecessor.
- Successor Lists & Replication: Storing keys on the top r successors so data survives sudden node crashes.
- Persistent Connection Pooling: Replacing per-request socket creation in NioClient with a shared Selector and cached SocketChannel connections.


