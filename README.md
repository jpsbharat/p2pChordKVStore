# p2pChordKVStore

This is a peer-to-peer (P2P) key-value storage engine built from scratch using pure Java NIO and the Chord DHT protocol.
It separates low-level binary socket networking from consistent hashing math, giving you a lightweight, production-style
base without heavy external networking frameworks like Netty or gRPC.

## Architectural Overview

The project is split into two core layers:

- Networking Layer (com.p2p.chord.net): Implements a custom, length-prefixed binary wire protocol over raw TCP sockets
  using Java NIO's Selector and SocketChannel.
- Routing & Ring Layer (com.p2p.chord.ring): Implements the mathematical ring space (0 to 2³² - 1), SHA-1 consistent
  hashing, and modular interval arithmetic required to locate nodes and keys on a circular topology.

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
                    │       └── NodeInfo.java
                    └── test/java/com/p2p/chord/
                    └── ChordRingTest.java

### com.p2p.chord.net (Transport & Framing)

- MessageType.java: Defines 1-byte operation codes (PING, FIND_SUCCESSOR, NOTIFY, PUT, GET, RESPONSE) to keep packet
  headers compact and fast to parse.
- Frame.java: Encodes and represents individual network packets using a 14-byte header (Magic + Type + CorrelationId +
  PayloadLength) followed by a variable-length byte payload. This solves TCP stream fragmentation and coalescing.
- NioServer.java: Runs a single event-loop thread (Selector) that accepts incoming connections and reads bytes into
  per-client ByteBuffer attachments. Once a full Frame arrives, it hands execution off to a 4-thread ExecutorService
  worker pool so slow disk or routing operations never block network I/O.
- NioClient.java: Provides a synchronous RPC helper that opens a SocketChannel, writes an encoded Frame, and blocks
  until the matching response Frame is read back.

### com.p2p.chord.ring (DHT Math & Identity)

- ChordId.java: Represents a 32-bit unsigned position on the Chord ring using a Java long (preventing Java's signed int
  overflow bugs). It hashes arbitrary keys via SHA-1 and implements isInHalfOpen(start, end) to evaluate \((start,
  end]\) intervals even when wrapping past 2³² - 1 back to 0.
- NodeInfo.java: An immutable record pairing a peer's host and port with its deterministic ChordId (hash("host:port")).

## Root & Test Packages

- Main.java: Bootstraps a node on a configurable port (default 9001), starts the NioServer with a basic echo/ACK
  handler, and runs a self-ping using NioClient to verify end-to-end framing.
- ChordRingTest.java: Uses JUnit 5 to verify edge cases in circular ring math, specifically testing keys that wrap
  across the zero boundary.

## Build & Runtime Characteristics

- Build System: Standard Maven 3.8+ layout (pom.xml) configured with maven-compiler-plugin (Java 17),
  maven-surefire-plugin (JUnit 5), and maven-jar-plugin (executable manifest pointing to Main).
- Zero Runtime Dependencies: Uses only standard java.nio, java.security, and java.util.concurrent APIs, producing a tiny
  JAR file (~10–15 KB) with fast startup times.
- Concurrency Model: Separates network I/O readiness (Selector thread) from request processing (ExecutorService worker
  threads), synchronizing outbound socket writes per channel to prevent interleaved frames.

## Current Scope vs. Next Milestones

Right now, the repository provides the transport engine and ring math, acting as a working NIO RPC node. To turn it into
a full Chord key-value cluster, the next components to layer on top are:

1. ChordNode State: Maintaining predecessor, successor, a 32-entry fingerTable, and a ConcurrentHashMap<String, byte[]>
   for local key-value storage.
2. Routing RPCs: Wiring FIND_SUCCESSOR, PUT, and GET handlers in NioServer to forward requests across peers.
3. Background Stabilization: Adding a ScheduledExecutorService to periodically run stabilize(), fixFingers(), and
   checkPredecessor().
4. Connection Pooling: Upgrading NioClient to reuse persistent SocketChannel connections per peer instead of opening a
   new TCP socket per hop.
