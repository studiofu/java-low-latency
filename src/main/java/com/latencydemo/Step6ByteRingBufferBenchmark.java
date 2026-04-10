package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.util.concurrent.TimeUnit;

/*
 Step6ByteRingBufferBenchmark - Lock-Free, Zero-Allocation Ring Buffer Using Byte Array Flyweights

 This benchmark demonstrates an advanced inter-thread communication pattern:
   - A lock-free ring buffer ("queue"), but instead of bare primitives, 
     the buffer holds reusable "flyweight" objects (TradeEvent), each containing a preallocated byte array.
   - Instead of passing String or wrapper objects, we copy the raw message bytes into the flyweight's array slot.
   - The buffer and all objects/arrays inside are preallocated at startup - 0 allocation in steady state.
   - Producer/consumer coordination is managed by volatile cursors; no locks are required.
   - This pattern matches high-frequency, low-latency Java trading engines, handling network payloads directly.

 Key Design Points:
   - Avoids all garbage except for the initial buffer/object allocation at startup.
   - Allows fast, zero-copy message passing between threads.
   - The approach is general: any type/size of payload can be handled without extra allocation.

 Use this step to compare ultimate allocation avoidance with previous benchmarks. You should see near-0 allocation rate and the lowest possible latencies, assuming the JIT compiles System.arraycopy to a fast memory move.
*/


// java -jar target/benchmarks.jar Step6ByteRingBufferBenchmark -prof gc

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Group)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step6ByteRingBufferBenchmark {

    // 1. The Container Object (Flyweight)
    public static class TradeEvent {
        // Pre-allocate the max size we expect a message to be (e.g., 256 bytes)
        public final byte[] payload = new byte[256];
        public int length = 0;
    }

    private final int CAPACITY = 1024;
    private final int MASK = CAPACITY - 1;
    
    // 2. The Ring Buffer holds Objects, not primitives
    private final TradeEvent[] ringBuffer = new TradeEvent[CAPACITY];

    private volatile long writeCursor = 0;
    private volatile long readCursor = 0;

    // Simulated network data
    private final byte[] incomingNetworkPacket = "AAPL,15050,100".getBytes();

    @Setup
    public void setup() {
        // 3. Pre-fill the Ring Buffer at startup! ZERO allocations later.
        for (int i = 0; i < CAPACITY; i++) {
            ringBuffer[i] = new TradeEvent();
        }
    }

    @Benchmark
    @Group("byteRing")
    @GroupThreads(1)
    public void producer() {
        long currentWrite = writeCursor;
        
        while (currentWrite - readCursor >= CAPACITY) {
            Thread.onSpinWait(); 
        }
        
        // 4. Get the PRE-ALLOCATED object from the slot
        TradeEvent event = ringBuffer[(int) (currentWrite & MASK)];
        
        // 5. Copy the raw bytes into the pre-allocated array.
        // System.arraycopy is a JVM intrinsic, often compiled down to 
        // a single hyper-fast CPU instruction.
        System.arraycopy(incomingNetworkPacket, 0, event.payload, 0, incomingNetworkPacket.length);
        event.length = incomingNetworkPacket.length;
        
        // Publish
        writeCursor = currentWrite + 1; 
    }

    @Benchmark
    @Group("byteRing")
    @GroupThreads(1)
    public void consumer() {
        long currentRead = readCursor;
        
        while (currentRead == writeCursor) {
            Thread.onSpinWait();
        }
        
        // 6. Read the mutated object
        TradeEvent event = ringBuffer[(int) (currentRead & MASK)];
        
        // Simulate reading the bytes (just touching the length to prevent JIT dead-code elimination)
        int receivedLength = event.length;
        
        readCursor = currentRead + 1;
    }
}