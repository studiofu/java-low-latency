package com.latencydemo;

import java.nio.ByteBuffer;


/*
This is a standalone Main.java application. You do not need JMH for this one; you can run it directly from your IDE or the command line.

This program combines every single piece of the puzzle we have built:

Off-Heap Memory: A DirectByteBuffer acting as our network receiver.

Zero Allocation: Primitive parsing with absolutely no strings or objects created.

Lock-Free Concurrency: A Producer thread and a Consumer thread communicating with zero synchronized blocks.

Mechanical Sympathy: A contiguous long[] Ring Buffer utilizing bitwise masking and busy-spinning.
*/

public class Main {

    // ==========================================
    // 1. THE RING BUFFER (Step 5)
    // ==========================================
    private static final int CAPACITY = 1024;
    private static final int MASK = CAPACITY - 1; // Used for ultra-fast bitwise wrapping
    private static final long[] ringBuffer = new long[CAPACITY];
    
    // Volatile cursors for lock-free thread communication
    private static volatile long writeCursor = 0;
    private static volatile long readCursor = 0;

    public static void main(String[] args) throws InterruptedException {
        System.out.println("Starting Extreme Low-Latency Trading Engine...\n");

        // ==========================================
        // 2. THE CONSUMER THREAD (Business Logic)
        // ==========================================
        Thread consumerThread = new Thread(() -> {
            long currentRead = readCursor;
            long totalTradedValue = 0;
            long messagesProcessed = 0;

            while (true) {
                // Spin-wait until the Producer writes something (Lock-Free!)
                while (currentRead == writeCursor) {
                    Thread.onSpinWait(); 
                }

                // Read the parsed price from the Ring Buffer
                long price = ringBuffer[(int) (currentRead & MASK)];
                
                // Do the business logic
                totalTradedValue += price;
                messagesProcessed++;
                
                // Move the cursor forward and publish to the Producer
                currentRead++;
                readCursor = currentRead;

                // Print progress every 2 million messages
                if (messagesProcessed % 2_000_000 == 0) {
                    System.out.println("Consumer: Processed " + messagesProcessed + 
                                       " trades. Running Total Value: " + totalTradedValue);
                }
            }
        });
        consumerThread.setDaemon(true); // Allows the JVM to exit when the Producer finishes
        consumerThread.start();

        // ==========================================
        // 3. THE PRODUCER THREAD (Network & Parsing)
        // ==========================================
        Thread producerThread = new Thread(() -> {
            // Off-Heap Buffer (Step 7)
            ByteBuffer directBuffer = ByteBuffer.allocateDirect(1024);
            
            // Simulated incoming network packet
            byte[] mockPacket = "AAPL,15050,100\n".getBytes();
            
            long currentWrite = writeCursor;
            int totalMessagesToProcess = 10_000_000;

            long startTime = System.nanoTime();

            // Simulate a massive flood of network traffic
            for (int i = 0; i < totalMessagesToProcess; i++) {
                
                // SIMULATE OS NETWORK I/O: 
                // The network card DMA writes directly into our Off-Heap buffer
                directBuffer.clear();
                directBuffer.put(mockPacket);
                
                // Parse the packet (Zero Allocation!)
                long price = 0;
                int offset = 5; // Skip "AAPL,"
                while (true) {
                    byte b = directBuffer.get(offset);
                    if (b == ',') break; // We found the end of the price
                    price = (price * 10) + (b - '0');
                    offset++;
                }

                // Wait if the Ring Buffer is full (Writer caught up to Reader)
                while (currentWrite - readCursor >= CAPACITY) {
                    Thread.onSpinWait();
                }

                // Publish the parsed price to the Ring Buffer
                ringBuffer[(int) (currentWrite & MASK)] = price;
                
                // Move the cursor forward to notify the Consumer
                currentWrite++;
                writeCursor = currentWrite;
            }

            long endTime = System.nanoTime();
            long durationMs = (endTime - startTime) / 1_000_000;
            
            System.out.println("\nProducer: Finished ingesting and parsing " + 
                               totalMessagesToProcess + " messages.");
            System.out.println("Total Time: " + durationMs + " ms");
            System.out.println("Throughput: " + (totalMessagesToProcess / durationMs) * 1000 + " messages per second!");
        });

        // Start the race!
        producerThread.start();
        
        // Wait for the producer to finish pumping all 10 million messages
        producerThread.join(); 
        
        // Give the consumer a tiny fraction of a second to catch up and process the final bytes
        Thread.sleep(100); 
        System.out.println("\nEngine Shutdown.");
    }
}