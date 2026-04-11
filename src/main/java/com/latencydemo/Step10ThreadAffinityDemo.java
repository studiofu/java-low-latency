package com.latencydemo;

import net.openhft.affinity.AffinityLock;
import net.openhft.affinity.AffinityStrategies;

/*
 * Step 10: Thread Affinity and CPU Pinning
 *
 * This demo uses the OpenHFT Affinity library to "pin" Java threads
 * to specific CPU cores. This is a common mechanical sympathy technique
 * in low-latency systems, as it minimizes cache movement and context switch overhead.
 *
 * - Producer Thread: Pinned to any available physical core.
 * - Consumer Thread: Pinned to a different physical core, ideally sharing the same
 *   CPU socket for L3 cache locality.
 *
 * Watch the console for output indicating which OS core each thread is running on.
 * You can also observe this with tools like 'htop' or 'taskset' (on Linux).
 *
 * NOTE: Actual pinning requires OS/hardware support and sufficient privileges.
 */

// mvn clean compile
// mvn exec:exec -Dexec.executable="java" -Dexec.args="-classpath %classpath com.latencydemo.Step10ThreadAffinityDemo"

// mvn clean package
// java -cp target/benchmarks.jar com.latencydemo.Step10ThreadAffinityDemo

public class Step10ThreadAffinityDemo {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("Starting OS-Level Thread Pinning Demo...\n");

        // Thread 1: The Producer
        Thread producerThread = new Thread(() -> {
            // 1. Acquire a lock on ANY available CPU core
            try (AffinityLock lock = AffinityLock.acquireLock()) {
                System.out.println("Producer Thread started and permanently pinned to CPU Core: " + lock.cpuId());
                
                // Keep the thread alive to hold the lock
                while (!Thread.currentThread().isInterrupted()) {
                    Thread.onSpinWait();
                }
            }
        });

        // Thread 2: The Consumer
        Thread consumerThread = new Thread(() -> {
            // 2. We want the Consumer on a DIFFERENT core to run in parallel, 
            // but ideally on the SAME physical CPU socket so they share L3 cache.
            try (AffinityLock lock = AffinityLock.acquireCore(false)) {
                System.out.println("Consumer Thread started and permanently pinned to CPU Core: " + lock.cpuId());
                
                while (!Thread.currentThread().isInterrupted()) {
                    Thread.onSpinWait();
                }
            }
        });

        producerThread.start();
        
        // Give the producer a millisecond to acquire its lock first
        Thread.sleep(10); 
        
        consumerThread.start();

        // Let them run for 3 seconds so you can see the output
        Thread.sleep(3000);
        producerThread.interrupt();
        consumerThread.interrupt();
        
        System.out.println("\nThreads released CPU locks and shutting down.");
    }
}