package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.util.concurrent.TimeUnit;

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