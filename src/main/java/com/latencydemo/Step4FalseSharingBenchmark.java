package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;


/*
 Step4FalseSharingBenchmark demonstrates the performance impact of "false sharing" in multi-threaded environments 
 and how careful layout (mechanical sympathy) can avoid it.

 False sharing occurs when threads on different cores modify distinct variables that happen to reside on the same 
 CPU cache line. Although the variables are logically independent, their proximity in memory causes unnecessary cache 
 coherence traffic: when one thread writes to its variable, the cache line must be invalidated or refreshed for all 
 cores, slowing down both threads.

 This benchmark uses an AtomicLongArray of 32 slots to simulate this phenomenon, contrasting two approaches:

   - Approach A ("False Sharing" group): Two threads simultaneously increment elements at indices 0 and 1. 
     Since these indices are just 8 bytes apart, and a typical cache line is 64 bytes, they reside on the same cache line.
     As both threads update their own element, they continually force each other's cache line out, causing cache "thrashing" 
     and greatly reducing throughput.

   - Approach B ("Padded" group): The same two-thread test, but now against indices 0 and 16. 
     These indices are separated by 128 bytes (16 x 8 bytes per long), so each is guaranteed to live on a different cache line. 
     As a result, the threads do not interfere via the cache, demonstrating far superior throughput.

 This pattern is why performance-critical concurrent code (queues, counters, etc) often 'pads' variables or spaces array entries
 far apart to avoid false sharing even at the expense of additional RAM.
*/


@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
// Scope.Group ensures a unique state instance is shared among threads in the same @Group
@State(Scope.Group)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step4FalseSharingBenchmark {

    // AtomicLongArray forces hardware-level cache line flushes for individual elements
    private final AtomicLongArray sharedData = new AtomicLongArray(32);

    // ==========================================
    // Approach A: False Sharing (Cache Thrashing)
    // Indices 0 and 1 are 8 bytes apart. 
    // They sit on the exact same 64-byte cache line.
    // ==========================================

    @Benchmark
    @Group("falseSharing")
    @GroupThreads(1)
    public void thread1_False() {
        sharedData.incrementAndGet(0);
    }

    @Benchmark
    @Group("falseSharing")
    @GroupThreads(1)
    public void thread2_False() {
        sharedData.incrementAndGet(1);
    }

    // ==========================================
    // Approach B: Mechanical Sympathy (Padded)
    // Indices 0 and 16 are 128 bytes apart (16 * 8 bytes). 
    // They safely live on completely different cache lines.
    // ==========================================

    @Benchmark
    @Group("padded")
    @GroupThreads(1)
    public void thread1_Padded() {
        sharedData.incrementAndGet(0);
    }

    @Benchmark
    @Group("padded")
    @GroupThreads(1)
    public void thread2_Padded() {
        sharedData.incrementAndGet(16);
    }
}