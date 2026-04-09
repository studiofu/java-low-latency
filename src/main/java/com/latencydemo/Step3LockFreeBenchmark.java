package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/*
 Step3LockFreeBenchmark demonstrates two different approaches to concurrent trade value accumulation:

   - Approach A (`processWithLock`): Uses a traditional synchronized (locked) method for updating a shared variable (`lockedVolume`). 
     All threads contend for the lock and only one can update at a time. This can cause thread blocking and limits scalability.

   - Approach B (`processLockFree`): Uses an `AtomicLong` (`atomicVolume`) to update the shared variable using
     lock-free, hardware-level atomic instructions (e.g., CAS – Compare-And-Swap). 
     This allows threads to update the value concurrently with minimal blocking, 
     leading to much better scalability and throughput on multi-core systems, especially under contention.

   Other key choices:
     - Scope.Benchmark is used so that all benchmark threads share the same state instance and therefore the same counters.
     - @Threads(4) ensures contention by running 4 threads against these shared state variables during the benchmark.

   This benchmark allows JMH to measure and contrast the latency and throughput impacts of lock-based vs. lock-free updates
   on shared state — a crucial consideration in building ultra-low-latency and high-concurrency systems.
*/


// java -jar target/benchmarks.jar Step3LockFreeBenchmark

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
// Scope.Benchmark means all threads share the SAME instance of this class
@State(Scope.Benchmark) 
// We are now hitting the state with 4 concurrent threads
@Threads(4) 
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step3LockFreeBenchmark {

    // Shared state we want to update
    private long lockedVolume = 0;
    private AtomicLong atomicVolume = new AtomicLong(0);

    // Simulated trade value we parsed from Step 2
    private long tradeValue = 1505000; 

    // Approach A: The traditional locked way
    // Threads queue up and block each other
    @Benchmark
    public synchronized void processWithLock() {
        lockedVolume += tradeValue;
    }

    // Approach B: The lock-free hardware-level way
    // Threads use CPU instructions to update safely without sleeping
    @Benchmark
    public void processLockFree() {
        atomicVolume.addAndGet(tradeValue);
    }
}