package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;


/*
Step7NetworkIOBenchmark - Simulating the Difference Between Standard Java Network I/O (with heap copy)
and Modern NIO "Zero-Copy" (direct buffer read)

This benchmark illustrates:
  - How typical Java socket I/O must copy data from the OS/kernel (off-heap) space into a Java heap array,
    introducing extra latency and allocations.
  - How using direct ByteBuffers and NIO, it's possible to process network packets straight from kernel space,
    reducing copy overhead and GC pressure—this is the principle behind frameworks like Netty, Aeron, Chronicle, etc.

Approach A (`socketReadAndParseHeap`): Simulates what happens during a classic Socket.read()—copy bytes into heap, parse.
Approach B (`zeroCopyParseDirect`): Simulates reading from a direct (off-heap) buffer already filled by the network driver.
*/

// java -jar target/benchmarks.jar Step7NetworkIOBenchmark

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step7NetworkIOBenchmark {

    // 1. MOCK KERNEL SPACE: This represents OS memory where the Network Card writes.
    private ByteBuffer kernelSpaceBuffer;
    
    // 2. USER SPACE HEAP: This represents our standard Java array.
    private byte[] heapBuffer;
    
    private final byte[] networkPacket = "AAPL,15050,100".getBytes();

    @Setup(Level.Trial)
    public void setup() {
        // Setup the Mock Kernel with the packet
        kernelSpaceBuffer = ByteBuffer.allocateDirect(networkPacket.length);
        kernelSpaceBuffer.put(networkPacket);
        
        // Setup our empty Java heap buffer
        heapBuffer = new byte[networkPacket.length];
    }

    // ==========================================
    // Approach A: Standard Java Socket I/O
    // The OS must physically copy the bytes into the Java Heap
    // ==========================================
    @Benchmark
    public long socketReadAndParseHeap() {
        // 1. The I/O Penalty: Copy from OS Kernel to Java Heap
        kernelSpaceBuffer.position(0);
        kernelSpaceBuffer.get(heapBuffer); // This simulates SocketInputStream.read()

        // 2. Parse from the Heap array
        long price = 0;
        int offset = 5; 
        while (heapBuffer[offset] != ',') {
            price = (price * 10) + (heapBuffer[offset] - '0');
            offset++;
        }
        return price;
    }

    // ==========================================
    // Approach B: NIO Direct Memory (Zero-Copy)
    // The NIC wrote to OS memory, and Java reads it directly. Zero copying!
    // ==========================================
    @Benchmark
    public long socketReadAndParseOffHeap() {
        // 1. NO COPY. We just rewind the buffer to simulate a new packet arriving via DMA.
        kernelSpaceBuffer.position(0);

        // 2. Parse directly from the OS-level memory
        long price = 0;
        int offset = 5; 
        while (kernelSpaceBuffer.get(offset) != ',') {
            price = (price * 10) + (kernelSpaceBuffer.get(offset) - '0');
            offset++;
        }
        return price;
    }
}