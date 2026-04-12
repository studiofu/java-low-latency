# low-latency-demo

A small Java 17 + Maven project that uses [JMH](https://openjdk.org/projects/code-tools/jmh/) to walk through common low-latency patterns: avoiding allocations, lock-free updates, cache-line effects, ring buffers, off-heap buffers, and simulated network I/O paths. A standalone `Main` ties the ideas together without JMH. **`Step14BidirectionalDemo`** adds a minimal real **`SocketChannel`** loop (framing, compaction) wired to the Disruptor; **`Step16NetworkBackpressureDemo`** adds **inbound** ring **`tryNext` / load shedding** and **outbound** **`OP_WRITE`** flush on the same patterns; **`Step17ReactorDemo`** shows **NIO `Selector`** multiplexing many clients on one event-loop thread (reactor pattern).

---

## What you built

You have successfully built and tested every layer of a High-Frequency Trading system in Java.

- **JMH:** You learned how to measure code without falling for JVM warmup traps. **Example:** **`SanityCheckBenchmark`** (explicit `@Warmup` / `@Measurement` / `@Fork`), **`SampleBenchmark`** (minimal harness check); other steps use the same JMH pattern.
- **Zero allocation:** You eliminated the Garbage Collector from your hot path. **Example:** **`Step2ZeroAllocationBenchmark`** (contrast **`Step1NaiveBenchmark`**); **`Main`** and **`Step6ByteRingBufferBenchmark`** apply the same idea in demos.
- **Lock-Free CAS:** You learned how threads communicate without blocking. **Example:** **`Step3LockFreeBenchmark`** (`AtomicLong` vs `synchronized`).
- **False sharing:** You protected CPU caches using memory padding. **Example:** **`Step4FalseSharingBenchmark`**.
- **The ring buffer:** You implemented the core lock-free data structure. **Example:** **`Step5RingBufferBenchmark`**; **`Main`** runs producer/consumer over a `long[]` ring.
- **The flyweight pattern:** You reused objects to eliminate memory allocations. **Example:** **`Step6ByteRingBufferBenchmark`** (pre-allocated `TradeEvent` slots).
- **Direct `ByteBuffer`:** You bypassed the JVM heap to read straight from OS memory. **Example:** **`Step7OffHeapBenchmark`**, **`Step7NetworkIOBenchmark`**, **`Main`**.
- **LMAX Disruptor:** You wired up production-grade architecture. **Example:** **`Step8DisruptorDemo`**.
- **Epsilon GC:** You mathematically proved your code produces zero garbage. **Example:** **`Step9EpsilonGCDemo`** (see JVM flags in source comments).
- **Thread affinity:** You locked your Java threads to physical hardware CPU cores. **Example:** **`Step10ThreadAffinityDemo`**.
- **Binary protocols:** You stripped away string parsing for native hardware memory access. **Example:** **`Step11BinaryParsingBenchmark`** (JMH: ASCII vs fixed binary); **`Step12BinaryDecoderDemo`** (Disruptor + flyweight decoders + **template-id / polymorphic** binary messages, ITCH-style type dispatch).
- **Real TCP + Disruptor:** You moved from mocked I/O buffers to a **`SocketChannel`** read loop with **length-prefixed** messages, **`ByteBuffer` compaction** for partial reads, and the Disruptor between the network reader and handlers — bidirectional traffic on one connection. **Example:** **`Step14BidirectionalDemo`**.
- **Disruptor backpressure (in-process):** You used **`RingBuffer.tryNext()`** and **`InsufficientCapacityException`** so a fast producer does not block when the ring is full — **load shedding** instead of stalling the producer. **Example:** **`Step15BackpressureDemo`** (synthetic burst; no sockets).
- **Network + backpressure:** You combined real TCP with a **small** Disruptor ring and a slow handler: the reader **sheds** frames when **`tryNext`** fails but still advances the parse buffer so the socket keeps draining; you **flush** non-blocking **`write`** with **`Selector`** / **`OP_WRITE`** when the kernel send buffer is full. **Example:** **`Step16NetworkBackpressureDemo`** (port **9002**).

---

## Low-latency Java: mindset and four pillars

**Mindset.** Treat Java as *C++ with a safety net*, not as a VM that should hide hardware. Mainstream Java leans on the heap, GC, and convenient APIs; low-latency work deliberately opts out where it matters and aims for **mechanical sympathy**—code shaped to how CPUs, caches, and I/O actually behave.

**1. Zero allocation (starve the GC).** GC pauses are unpredictable and can cost milliseconds—fatal for time-sensitive I/O. On the hot path, avoid steady-state **`new`**; pre-allocate and reuse (flyweights, pools, fixed slots). In this repo: **`Step2ZeroAllocationBenchmark`**, **`Step6ByteRingBufferBenchmark`**, **`Step9EpsilonGCDemo`**.

**2. Lock-free concurrency (do not block the hot path).** OS scheduling and **`synchronized`** contended locks add latency and jitter. Prefer atomics (CAS), single-writer ring buffers, and libraries like the **Disruptor** so threads coordinate with **volatile** visibility and bounded structures instead of blocking. In this repo: **`Step3LockFreeBenchmark`**, **`Step5RingBufferBenchmark`**, **`Step8DisruptorDemo`**, **`Step15BackpressureDemo`**.

**3. Mechanical sympathy (own the hardware).** Memory is not a flat abstraction: cache lines, NUMA, and false sharing matter. Pin critical threads to cores where it helps, pad or isolate hot counters to avoid **false sharing**, and keep working sets cache-friendly. In this repo: **`Step4FalseSharingBenchmark`**, **`Step10ThreadAffinityDemo`**.

**4. Native I/O and binary data (fewer copies, less parsing).** Text protocols (JSON/XML) and heavy boxing burn CPU; blocking one-thread-per-socket models do not scale. Use **NIO** (`Selector`, **`SocketChannel`**, non-blocking I/O), **direct `ByteBuffer`** for data that should stay off the hot heap path, and **fixed binary layouts** (and tools like **SBE** in production) so reads map to a few memory accesses. In this repo: **`Step7OffHeapBenchmark`**, **`Step7NetworkIOBenchmark`**, **`Step11BinaryParsingBenchmark`**, **`Step12BinaryDecoderDemo`**, **`Step14BidirectionalDemo`**, **`Step16NetworkBackpressureDemo`**, **`Step17ReactorDemo`**.

**Throughput vs predictability.** *Throughput-oriented* Java optimizes total work per minute (virtual threads, JSON, normal GC tuning, many users). *Low-latency* Java optimizes **bounded time** for a single message path—pinned threads, binary memory, zero steady-state allocation, and ring-style handoffs—so one feed or order path can stay in the microsecond range, at the cost of stricter design constraints.

---

## Programs overview

| File | Role |
|------|------|
| **`SampleBenchmark`** | Minimal JMH sanity check: single `@Benchmark` (`baselineIncrement`) to verify the harness and shaded JAR work. |
| **`SanityCheckBenchmark`** | Small tutorial benchmark with explicit `@Warmup` / `@Measurement` / `@Fork`; simple integer work in `testMethod`. |
| **`Step1NaiveBenchmark`** | **Baseline “slow path”:** `String.split`, `Double`/`Long` wrappers, `Trade` objects, `HashMap` — high allocation and GC pressure (compare with `-prof gc`). |
| **`Step2ZeroAllocationBenchmark`** | **Zero-allocation parsing:** fixed-point price in bytes (`15050`), manual ASCII parse from `byte[]`, primitive `long[]` instead of `Map` — minimal garbage vs Step 1. |
| **`Step3LockFreeBenchmark`** | **Locks vs atomics:** shared counter updated under `synchronized` vs `AtomicLong` with `@Threads(4)` contention. |
| **`Step4FalseSharingBenchmark`** | **False sharing:** two threads increment adjacent `AtomicLongArray` slots (same cache line) vs spaced (“padded”) indices — shows cache-line interference. |
| **`Step5RingBufferBenchmark`** | **Producer/consumer:** `ArrayBlockingQueue<Long>` (locks + boxing) vs custom `long[]` ring buffer with volatile cursors, `& MASK` indexing, `Thread.onSpinWait()`. |
| **`Step6ByteRingBufferBenchmark`** | **Byte ring + flyweights:** pre-allocated `TradeEvent` slots with fixed `byte[]` payloads; copy message bytes with `System.arraycopy`; still lock-free cursors, no steady-state allocation. |
| **`Step7OffHeapBenchmark`** | **Heap vs direct buffer:** same fixed-point parse from `byte[]` vs `ByteBuffer.allocateDirect` — illustrates off-heap parsing style and GC isolation (real NIC path still involves kernel buffers; see Step7 network). |
| **`Step7NetworkIOBenchmark`** | **Simulated I/O path:** a direct buffer stands in for “kernel” data; **`socketReadAndParseHeap`** copies into a heap `byte[]` then parses vs **`socketReadAndParseOffHeap`** parsing from the direct buffer without that extra copy step in the benchmark. |
| **`Step8DisruptorDemo`** | **LMAX Disruptor:** library ring buffer, wait strategy, pre-allocated events — compare with hand-rolled Steps 5–6. |
| **`Step9EpsilonGCDemo`** | **Epsilon GC stress test:** no collector; 1B messages on a small heap if the path stays allocation-free (see source for JVM flags). |
| **`Step10ThreadAffinityDemo`** | **CPU pinning:** OpenHFT `AffinityLock` for producer/consumer cores. |
| **`Step11BinaryParsingBenchmark`** | **JMH:** ASCII vs binary fixed layout in direct buffers. |
| **`Step12BinaryDecoderDemo`** | **Polymorphic binary + Disruptor:** direct-buffer payloads, per-message-type flyweight decoders (template id → switch), zero-allocation decode path — pattern used by exchange-style feeds (see comments on ITCH / MDP3). |
| **`Step14BidirectionalDemo`** | **Bidirectional TCP + Disruptor:** in-process exchange **server** and **client** on **`SocketChannel`** (localhost **9001**); non-blocking **`read`**, receive-buffer **`compact()`**, length-prefixed frames, server **push** (market data) and client **request/response** (orders) on the same socket; copies complete frames into pre-allocated **`RawNetworkEvent`** slots and **`publish`**es to the Disruptor — teaching bridge from **`Step7NetworkIOBenchmark`** to the “Real I/O” checklist (not production backpressure or tuning). |
| **`Step15BackpressureDemo`** | **Disruptor load shedding (no network):** tiny ring + slow **`EventHandler`**; fast producer uses **`tryNext()`** / **`InsufficientCapacityException`** to **drop** when full — same idea as keeping an ingest thread from blocking on **`next()`** (wording in source: not a literal “TCP” thread). |
| **`Step16NetworkBackpressureDemo`** | **TCP + Disruptor backpressure:** same framing as Step 14 on port **9002**; server **floods** market data while the client uses a **small** ring and **`tryNext`** to **shed** inbound frames when the handler lags; **`writeFully`** uses **`OP_WRITE`** so client/server **non-blocking writes** complete when send buffers fill; client still sends a burst of orders. |
| **`Step17ReactorDemo`** | **NIO reactor (multiplexing):** one **`Selector`** event loop accepts and reads many **`SocketChannel`** clients on localhost **9003**; separate broadcaster thread fans out market data; client fleet uses the same pattern — illustrates **one thread waiting on many sockets** vs thread-per-connection. |
| **`Main`** | **Demo app (no JMH):** producer thread fills a `DirectByteBuffer`, zero-allocation parse, publishes parsed price to a lock-free `long[]` ring buffer; consumer spin-waits and aggregates. Prints throughput after 10M messages. |

**Suggested learning order:** Sample → SanityCheck → Step1 → Step2 → Step3 → Step4 → Step5 → Step6 → Step7 (OffHeap + NetworkIO) → `Main` → Step8 → Step9 → Step10 → Step11 → Step12 → Step14 → Step15 → Step16 → Step17.

---

## Limits of this demo & follow-up topics

This repo is enough to **teach** common low-latency Java patterns. It is **not** a production trading stack. Use the checklist below to go deeper when you are ready.

### Real I/O and the network stack

- Replace mocked buffers with a real **`SocketChannel`** (or datagram) loop: non-blocking `read`, **`ByteBuffer` compaction** for partial messages, and backpressure when the app cannot keep up. **`Step14BidirectionalDemo`** shows the framing + compaction + Disruptor handoff pattern in the small; **`Step16NetworkBackpressureDemo`** adds a **minimal** version of **bounded-ring shedding** and **writable-socket** flushing — still not production session management or kernel tuning.
- Study **zero-copy and fewer-copy paths** where the OS and JDK allow them (for example `FileChannel.transferTo` / `transferFrom` in some file/socket scenarios). A typical socket `read` into a heap array still implies a copy from kernel buffers.
- Optional advanced paths: **kernel bypass** or specialized stacks (Aeron-style messaging, DPDK-style user-space I/O) — high complexity and operational cost.

### Binary protocols and market-data shape (Steps 11–12)

The repo stops at **fixed layouts + template dispatch** in process memory. Real venue feeds add more moving parts:

- **Framing and session state:** message boundaries on the wire (length-prefix framing in **`Step14BidirectionalDemo`** and **`Step16NetworkBackpressureDemo`**), heartbeats, session handshakes, and **sequence / gap handling** (detect missing packets, replay).
- **Time and ordering:** **exchange timestamps**, **corporate actions**, instrument lifecycle — your decoders must stay aligned with the spec revision you run against.
- **Endianness, alignment, and padding:** wire formats may differ from your demo’s `ByteBuffer` defaults; watch for **unaligned reads** and **versioned** message layouts.
- **Schema evolution:** production teams often use **code generators** (e.g. **SBE**, **Protocol Buffers**) or strict spec PDFs; **backward compatibility** is a first-class problem.
- **ITCH / MDP3-style feeds** (mentioned in **`Step12BinaryDecoderDemo`** comments) are useful mental models; integrating them means **licensing**, **physical connectivity**, and **operational monitoring**, not just parsing.

### JVM and runtime

- **GC choice and tuning:** compare G1 with low-pause collectors (ZGC, Shenandoah) for your allocation profile; size the heap and tune pause goals explicitly.
- **Epsilon GC (`-XX:+UseEpsilonGC`):** **`Step9EpsilonGCDemo`** shows how to **prove** a path is allocation-free in a test harness; it is **not** a production collector for long-lived heaps (no reclamation — heap fills until `OutOfMemoryError`).
- **Heap and startup:** `-Xms` / `-Xmx`, `-XX:MaxDirectMemorySize`, **`AlwaysPreTouch`** if you care about first-touch latency.
- **JIT and deoptimization:** JMH warms up code; in real services, watch for **tiered compilation**, uncommon branches, and **class loading** on warm paths.
- **Safepoints:** some JVM operations and tooling add jitter; profile in configurations close to production.

### OS and hardware

- **CPU isolation and pinning:** dedicate cores to hot threads; avoid sharing with noisy neighbors. **`Step10ThreadAffinityDemo`** uses **OpenHFT Affinity** — in production, combine with **OS-level** isolation (`isolcpus`, cgroups, power management) and validate on **your** OS (behavior and privileges differ from Linux to Windows).
- **NUMA:** on multi-socket hosts, memory and thread placement affect latency.
- **Huge pages** (where applicable), **interrupt moderation**, NIC queues (**RSS**, multiqueue), and OS/network tuning for your workload.

### Lock-free structures and correctness

- Ring buffers here are **educational** (for example single-producer / single-consumer style). Production designs need explicit **happens-before** reasoning (`volatile`, `VarHandle`, or patterns from mature libraries).
- Study **memory ordering**, **safe publication** of writes, **ABA** if reusing slots, and bounded-queue **full/empty** protocols under the **Java Memory Model**.
- **LMAX Disruptor** (Steps 8, 12, 14, 15, and 16): **`YieldingWaitStrategy`** here is a teaching default — under extreme latency goals you would compare **busy-spin**, **blocking**, and **lite** strategies, **`ProducerType.MULTI`**, **exception handlers**, and **dependency graphs** (multi-stage pipelines), not only a single producer and one handler.

### Profiling and proof

- **JMH** — microbenchmarks; guard against dead-code elimination (blackholes, realistic harness).
- **JDK Flight Recorder (JFR)** — allocation, GC, locks, hot methods in realistic runs.
- **async-profiler** — CPU flame graphs, allocation profiles.
- On Linux, **perf** or **eBPF** for kernel- and hardware-level visibility.

---

## JMH and Maven: what the `pom.xml` is doing

You need **JDK 17+** and **Maven**. The benchmark harness comes from two **dependencies** plus two **build plugins** (different things).

### Dependencies (what you add under `<dependencies>`)

| Artifact | Role |
|----------|------|
| **`jmh-core`** | **Runtime:** annotations, runner, and `org.openjdk.jmh.Main` — everything needed to **execute** benchmarks after compile. |
| **`jmh-generator-annprocess`** (often `scope: provided`) | **Compile-time only:** a **Java annotation processor** (not a Maven `<plugin>`). It scans `@Benchmark` (and related JMH annotations) and **generates** `META-INF/BenchmarkList` plus glue code so the harness can **discover** your benchmarks. Without this processor running, `java -jar …/benchmarks.jar` can fail with **missing `BenchmarkList`**. |

`provided` means: needed to **compile** your benchmark sources, but not required on the classpath when you only run a **pre-built** fat JAR (the generated metadata is already inside the JAR).

### `maven-compiler-plugin` + `annotationProcessorPaths`

The block in `pom.xml` that configures **`annotationProcessorPaths`** → **`jmh-generator-annprocess`** tells **`javac`** to **run** that processor on every compile. Relying on the dependency alone is not always enough across Maven/IDE setups; **explicit processor paths** are the reliable way to ensure benchmarks are registered.

### `maven-shade-plugin`

**Shading** builds one **uber JAR** (fat JAR): your classes **plus** `jmh-core` and its transitives merged into a single file. That is why you can run:

```bash
java -jar target/benchmarks.jar
```

without a long `-cp` listing every dependency. The shade configuration sets **`Main-Class: org.openjdk.jmh.Main`** so `java -jar` knows the entry point. Shading is **packaging**; it does **not** generate `BenchmarkList` — that is still the compiler + annotation processor.

**Summary:** **`jmh-generator-annprocess`** = compile-time code generation; **`maven-compiler-plugin`** = make sure `javac` runs it; **`maven-shade-plugin`** = bundle everything into one runnable JAR.

---

## Setup

1. **Java 17 or newer**
   ```bash
   java -version
   ```

2. **Maven** — [https://maven.apache.org/download.cgi](https://maven.apache.org/download.cgi)

3. **Build** (from the directory that contains `pom.xml`):
   ```bash
   mvn clean package
   ```
   Produces **`target/benchmarks.jar`** (shaded; main class `org.openjdk.jmh.Main`).

4. **Run all benchmarks**
   ```bash
   java -jar target/benchmarks.jar
   ```

5. **List benchmarks**
   ```bash
   java -jar target/benchmarks.jar -l
   ```

6. **Run one class** (examples)
   ```bash
   java -jar target/benchmarks.jar Step1NaiveBenchmark
   java -jar target/benchmarks.jar Step5RingBufferBenchmark
   ```

7. **Standalone demo** (not JMH)
   ```bash
   mvn -q compile
   java -cp target/classes com.latencydemo.Main
   ```
   Or run `com.latencydemo.Main` from your IDE.

8. **Disruptor demos** (`Step8DisruptorDemo`, **`Step12BinaryDecoderDemo`**, **`Step14BidirectionalDemo`**, **`Step15BackpressureDemo`**, **`Step16NetworkBackpressureDemo`**, etc.) need **Disruptor** (and any other deps) on the classpath — use your IDE’s “run with Maven dependencies,” or build a classpath (e.g. `dependency:build-classpath`), or run with the Exec plugin, e.g.  
   `mvn -q compile exec:java "-Dexec.mainClass=com.latencydemo.Step12BinaryDecoderDemo"`  
   `mvn -q compile exec:java "-Dexec.mainClass=com.latencydemo.Step14BidirectionalDemo"`  
   `mvn -q compile exec:java "-Dexec.mainClass=com.latencydemo.Step16NetworkBackpressureDemo"`  
   On **PowerShell**, quote the **entire** `-Dexec.mainClass=…` argument so Maven receives it as one token.

---

## Example: GC profiler (Step1 vs Step2)

Allocations dominate in the naive style; zero-allocation parsing should show ~no allocation per op.

```bash
java -jar target/benchmarks.jar Step1NaiveBenchmark -prof gc
java -jar target/benchmarks.jar Step2ZeroAllocationBenchmark -prof gc
```

`gc.alloc.rate.norm` is bytes allocated per operation. Example snapshot (your numbers will vary):

**Step1 (naive)** — heavy allocation:
```
Benchmark                                            Mode  Cnt     Score    Error   Units
Step1NaiveBenchmark.processTrade                     avgt    5   113.157 ±  1.635   ns/op
Step1NaiveBenchmark.processTrade:gc.alloc.rate avgt    5  2629.248 ± 37.781  MB/sec
Step1NaiveBenchmark.processTrade:gc.alloc.rate.norm  avgt    5   312.001 ±  0.001    B/op
```

**Step2 (zero allocation)** — near-zero `B/op`:
```
Benchmark                                                     Mode  Cnt   Score    Error   Units
Step2ZeroAllocationBenchmark.processTrade                     avgt    5   5.658 ±  0.014   ns/op
Step2ZeroAllocationBenchmark.processTrade:gc.alloc.rate       avgt    5   0.007 ±  0.001  MB/sec
Step2ZeroAllocationBenchmark.processTrade:gc.alloc.rate.norm  avgt    5   ~0 B/op
Step2ZeroAllocationBenchmark.processTrade:gc.count            avgt    5 ~0 counts
```

---

## Build and run (short reference)

```bash
mvn clean package
java -jar target/benchmarks.jar
```
