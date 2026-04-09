package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;

/*
In real systems, you usually have a "Producer" thread 
(reading from the network) and a "Consumer" thread (processing the business logic).
 The traditional Java way to pass data between them is an ArrayBlockingQueue. 
 But ArrayBlockingQueue uses a heavy ReentrantLock under the hood. 
 Every time a thread puts or takes an item, it locks the queue, forcing the other thread to wait.
*/

/*
This benchmark demonstrates two major approaches to passing data between producer and consumer threads:

1. ArrayBlockingQueue (Approach A):
   - Standard Java concurrent queue, which is backed by an array.
   - Thread-safe, uses internal ReentrantLocks to provide safe multi-threading.
   - Every put or take operation acquires a lock, causing contention under high throughput.
   - Each put needs to autobox primitives – that is, 'long' becomes 'Long', which generates garbage (GC pressure).

2. Custom Lock-Free Ring Buffer (Approach B):
   - A manually-managed array (primitive type), with two cursors: writeCursor and readCursor.
   - Uses bitwise masking for index calculation (when buffer size is power of 2).
   - Highly efficient, avoids locks and minimizes cache contention.
   - No garbage: we store bare primitives, so no boxing/unboxing/allocation required for each operation.
   - Volatile cursors ensure visibility between threads but may need extra cache line padding (not shown here) to avoid performance pitfalls like false sharing.
   - The buffer is bounded; a busy-wait is used if the producer overtakes the consumer or vice versa.

This class is designed to allow JMH (Java Microbenchmark Harness) to compare both patterns fairly, using JMH's @Group annotation to group producer and consumer threads together in the same experiment. The same payload and buffer size are used for both approaches for an apples-to-apples comparison.

To run: `mvn clean install` and then execute the built benchmarks JAR with `java -jar target/benchmarks.jar`

Outputs will reveal tradeoffs in throughput and latency caused by synchronization, autoboxing, and memory layout.
*/

// java -jar target/benchmarks.jar Step5RingBufferBenchmark


@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Group)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step5RingBufferBenchmark {

    // ==========================================
    // Approach A: Standard Java ArrayBlockingQueue
    // Uses ReentrantLocks under the hood.
    // ==========================================
    private final ArrayBlockingQueue<Long> queue = new ArrayBlockingQueue<>(1024);

    @Benchmark
    @Group("blockingQueue")
    @GroupThreads(1)
    public void producer_Queue() throws InterruptedException {
        queue.put(15050L); // Autoboxes to Long (Garbage!)
    }

    @Benchmark
    @Group("blockingQueue")
    @GroupThreads(1)
    public void consumer_Queue() throws InterruptedException {
        queue.take();
    }

    // ==========================================
    // Approach B: Custom Lock-Free Ring Buffer
    // Zero Allocation, Contiguous Memory, Volatile Cursors
    // ==========================================
    
    // Size must be a power of 2 for fast bitwise masking (1024)
    private final long[] ringBuffer = new long[1024]; 
    private final int MASK = 1024 - 1; 
    
    // Volatile cursors (In a production system, we would pad these to prevent False Sharing!)
    private volatile long writeCursor = 0;
    private volatile long readCursor = 0;

    @Benchmark
    @Group("ringBuffer")
    @GroupThreads(1)
    public void producer_RingBuffer() {
        long currentWrite = writeCursor;
        
        // Wait if the buffer is full (writer caught up to reader)
        while (currentWrite - readCursor >= 1024) {
            Thread.onSpinWait(); // Tells the CPU we are in a busy-wait loop
        }
        
        // Bitwise AND (&) is a lightning-fast way to do modulo (%) wrapping
        // This is a very efficient way to wrap the index around the buffer
        // It is equivalent to: currentWrite % 1024
        ringBuffer[(int) (currentWrite & MASK)] = 15050L;
        
        // Volatile write publishes the data to the consumer
        writeCursor = currentWrite + 1; 
    }

    @Benchmark
    @Group("ringBuffer")
    @GroupThreads(1)
    public void consumer_RingBuffer() {
        long currentRead = readCursor;
        
        // Wait if the buffer is empty (reader caught up to writer)
        while (currentRead == writeCursor) {
            Thread.onSpinWait();
        }
        
        // Read the item
        long item = ringBuffer[(int) (currentRead & MASK)];
        
        // Update the read cursor
        readCursor = currentRead + 1;
    }
}