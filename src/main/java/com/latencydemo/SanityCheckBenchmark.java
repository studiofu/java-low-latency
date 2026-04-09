package com.latencydemo;

import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

// Measure the average time it takes to execute the method
@BenchmarkMode(Mode.AverageTime)
// Output the results in nanoseconds
@OutputTimeUnit(TimeUnit.NANOSECONDS)
// Keep the state of variables across iterations for each thread
@State(Scope.Thread)
// 2 warmup iterations to let the JIT compiler do its job
@Warmup(iterations = 2, time = 1, timeUnit = TimeUnit.SECONDS)
// 3 measurement iterations to get our actual data
@Measurement(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
// Run in a single distinct JVM process
@Fork(1)
public class SanityCheckBenchmark {

    @Benchmark
    public int testMethod() {
        // A simple operation to measure
        int a = 1;
        int b = 2;
        int sum = a + b;
        return sum;
    }
}
