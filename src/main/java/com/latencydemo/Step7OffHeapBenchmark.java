package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

/*
 Step7OffHeapBenchmark - Direct (Off-Heap) Memory Access

 This class compares parsing from a standard Java on-heap byte array versus a 
 direct (off-heap) ByteBuffer.

 Why do we need Off-Heap ("Direct") Memory?
  - In ultra-high-performance systems (e.g., low-latency trading engines), on-heap memory
    is subject to Java Garbage Collector (GC) pauses, object movement, and fragmentation.
  - Off-heap memory (via ByteBuffer.allocateDirect) is managed outside the JVM heap,
    allowing for:
      * Larger memory regions unconstrained by JVM GC limits.
      * Absolute control over the memory lifecycle (allocated/released manually).
      * Reduced GC overhead—no GC scanning, no object references.
      * Direct access to OS/NIC/network memory for ultra-fast I/O, especially when interfacing
        with native code, persistent memory, or kernel bypass/network stacks (e.g., Aeron, Chronicle, Netty).

  In this benchmark, we see that parsing logic can be nearly identical between heap and off-heap buffers,
  but the off-heap approach eliminates garbage and GC impact, which is crucial at very high message rates.
*/

/**
 * in actual production systems.
 * In standard Java (the slow way), you use java.net.Socket and get an InputStream. 
 * This forces the OS to copy the data into the Java Heap.
 * In Low-Latency Java (the fast way), we use Java NIO (New I/O). 
 * Specifically, we use a SocketChannel combined with a DirectByteBuffer.
 * The directbuffer maybe 1500 bytes long.
 * however, the data is only 100 bytes long.
 * after, we read the data from the directbuffer, we can avoid the copy overhead.
 * but if the remaining data is incomplete, we need to use compact()
 * to compact the data into the beginning of the buffer and read the data from channel.
 */


/*
 * Practical Questions in Off-Heap Buffer Management:
 *
 * 1. If the buffer is 1500 bytes, but each message is 200 bytes, what happens if 
 *    the remaining data in the buffer is just half of the message?
 *
 *    - Example: Suppose we have read up to buffer position 1450. Only 50 bytes remain, but a message requires 200 bytes.
 *    - Issue: The buffer does not have enough bytes left for a *complete* message.
 *    - Handling:
 *        * Before processing a message, always check that enough data remains in the buffer.
 *        * If only a partial message is available:
 *              - Use buffer.compact() to move any incomplete message bytes to the beginning of the buffer.
 *              - Perform a new read from the channel to fill the buffer with more data.
 *              - Only parse messages when you have verified that the full message is present.
 *        * This "sliding window" approach ensures incomplete messages never cause parsing errors or data loss.
 *
 * 2. What if buffer is 1500 bytes, but the message is 8000 bytes? How to handle?
 *
 *    - Problem: The buffer cannot hold the entire message at once (message > buffer).
 *    - Handling:
 *        * You must read and assemble the message in *chunks*.
 *        * Approach:
 *             1. Allocate a temporary (possibly heap or off-heap) message assembly area of size 8000 bytes.
 *             2. Read data from the channel into the buffer.
 *             3. After each buffer fill, copy the relevant chunk of bytes from the buffer into the assembly area.
 *             4. Repeat until the full message is built (i.e., 8000 bytes received in total).
 *             5. Once the message is complete, process it and clear the assembly buffer.
 *        * It is common in high-performance protocols (FIX, custom binary) to support message framing to know
 *          when a "full" message has arrived, regardless of how many reads it took.
 *
 *    - Summary: 
 *        * If messages fit in the buffer, handle partial messages using compact().
 *        * If messages are larger than the buffer, use an external accumulator and collect chunks until complete.
 */



@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step7OffHeapBenchmark {

    private final byte[] heapBytes = "AAPL,15050,100".getBytes();
    private final ByteBuffer directBuffer;

    public Step7OffHeapBenchmark() {
        // Allocate memory directly in the OS, outside the JVM Garbage Collector
        directBuffer = ByteBuffer.allocateDirect(heapBytes.length);
        directBuffer.put(heapBytes);
    }

    // ==========================================
    // Approach A: Standard Heap Array Parsing
    // ==========================================
    @Benchmark
    public long parseFromHeap() {
        long price = 0;
        int offset = 5; // Start right after "AAPL,"

        while (heapBytes[offset] != ',') {
            price = (price * 10) + (heapBytes[offset] - '0');
            offset++;
        }
        return price;
    }

    // ==========================================
    // Approach B: Off-Heap Direct Buffer Parsing
    // ==========================================
    @Benchmark
    public long parseFromOffHeap() {
        long price = 0;
        int offset = 5; // Start right after "AAPL,"

        // We read directly from OS memory, bypassing the Java Heap
        while (directBuffer.get(offset) != ',') {
            price = (price * 10) + (directBuffer.get(offset) - '0');
            offset++;
        }
        return price;
    }
}