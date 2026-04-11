package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step11BinaryParsingBenchmark {

    private ByteBuffer asciiBuffer;
    private ByteBuffer binaryBuffer;

    @Setup
    public void setup() {
        // ==========================================
        // 1. Setup the ASCII Buffer (The old way)
        // ==========================================
        byte[] asciiBytes = "AAPL,15050,100\n".getBytes();
        asciiBuffer = ByteBuffer.allocateDirect(asciiBytes.length);
        asciiBuffer.put(asciiBytes);

        // ==========================================
        // 2. Setup the Binary Buffer (The HFT way)
        // ==========================================
        binaryBuffer = ByteBuffer.allocateDirect(16);
        
        // Simulating how a Binary Protocol (like SBE) structures a message:
        binaryBuffer.putInt(0, 1094795596); // Mock integer representing "AAPL"
        binaryBuffer.putLong(4, 15050L);    // 8-byte price exactly at offset 4
        binaryBuffer.putInt(12, 100);       // 4-byte size exactly at offset 12
    }

    @Benchmark
    public long parseAsciiString() {
        long price = 0;
        int offset = 5; // Skip the 5 bytes for "AAPL,"
        
        // Loop, branch, multiply, and add...
        while (true) {
            byte b = asciiBuffer.get(offset);
            if (b == ',') break;
            price = (price * 10) + (b - '0');
            offset++;
        }
        return price;
    }

    @Benchmark
    public long parseBinaryMemory() {
        // NO LOOPS. NO MATH. NO BRANCHING.
        // Just grab the exact 8 bytes from index 4.
        return binaryBuffer.getLong(4);
    }
}