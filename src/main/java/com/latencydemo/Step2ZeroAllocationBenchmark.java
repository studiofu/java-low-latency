package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.util.concurrent.TimeUnit;

/*
 Step2ZeroAllocationBenchmark demonstrates a minimal allocation, low-latency approach to trade processing.

 Key optimizations in this benchmark:
   1. **Avoids Strings and Object Allocations:** The incoming "message" is stored as a pre-allocated byte array, simulating network-level buffers to avoid String or wrapper allocations entirely.
   2. **Manual, Zero-Allocation Parsing:** Parses trade fields (symbol, price, size) directly from the byte array using ASCII arithmetic. Unlike `Integer.valueOf`, this uses primitive math to avoid object or temporary array creation.
   3. **Pre-Allocated State:** Instead of a HashMap, uses a large, fixed-size long[] array (`volumeArray`) for trade volume, indexed via a dictionary-mapping simulation (here, always "AAPL"→0).
   4. **Fixed-point Representation:** Price is represented as an integer (e.g., 15050 instead of 150.50), eliminating floating-point parsing/boxing and boosting performance.
   5. **No Domain Objects:** No Trade objects, no autoboxing, no Map.Entry — the method performs all operations with byte, int, and long, creating zero garbage.
   6. **Benchmark Focus:** This is a code style used for maximum throughput and minimal GC, as required in ultra-low-latency, high-throughput trading systems.

 Compare this to Step1NaiveBenchmark, and observe the dramatic reduction in allocations (`gc.alloc.rate.norm` should be ~0), and also latency improvement.

 The implementation is intentionally single-symbol ("AAPL") and hardwired; a production version would require fast symbol lookups and variable mapping.
*/

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step2ZeroAllocationBenchmark {

    // 1. Simulate an incoming network buffer (avoiding String objects)
    // Notice the price is 15050 (fixed point) instead of 150.50
    private byte[] incomingMessage = "AAPL,15050,100".getBytes(); 

    // 2. Pre-allocated primitive array instead of a HashMap
    // We assume the symbol "AAPL" maps to index 0 via a dictionary lookup.
    private long[] volumeArray = new long[128];

    @Benchmark
    public void processTrade() {
        int offset = 0;

        // Skip the symbol part until we hit the first comma
        while (incomingMessage[offset] != ',') {
            offset++;
        }
        int symbolId = 0; // Simulating dictionary routing (AAPL -> 0)
        offset++; // Skip the comma

        // 3. Custom zero-allocation integer parsing for Price
        long price = 0;
        while (incomingMessage[offset] != ',') {
            // Convert ASCII byte to number: '5' (byte 53) - '0' (byte 48) = 5
            price = (price * 10) + (incomingMessage[offset] - '0');
            offset++;
        }
        offset++; // Skip the comma

        // Custom zero-allocation integer parsing for Size
        long size = 0;
        while (offset < incomingMessage.length) {
            size = (size * 10) + (incomingMessage[offset] - '0');
            offset++;
        }

        // 4. Update state with primitive math (0 objects created!)
        long tradeValue = price * size;
        volumeArray[symbolId] += tradeValue;
    }
}