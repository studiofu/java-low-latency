package com.latencydemo;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;

// mvn clean compile
// mvn exec:java "-Dexec.mainClass=com.latencydemo.Step15BackpressureDemo"

public class Step15BackpressureDemo {

    // 1. The Flyweight Event
    public static class MarketTick {
        public long price;
    }

    // 2. The SLOW Consumer (The Bottleneck)
    public static class SlowAlgoHandler implements EventHandler<MarketTick> {
        public long processedCount = 0;

        @Override
        public void onEvent(MarketTick event, long sequence, boolean endOfBatch) throws Exception {
            // SIMULATE A SLOW SYSTEM: 
            // Maybe this is a slow database write, or a heavy machine learning model.
            // It takes 1 full millisecond to process ONE message.
            Thread.sleep(1); 
            processedCount++;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        System.out.println("Starting Backpressure & Load Shedding Demo...\n");

        // Create a TINY Ring Buffer (capacity of 16) so it fills up almost instantly
        Disruptor<MarketTick> disruptor = new Disruptor<>(
                MarketTick::new, 16, DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE, new YieldingWaitStrategy());

        SlowAlgoHandler slowConsumer = new SlowAlgoHandler();
        disruptor.handleEventsWith(slowConsumer);
        RingBuffer<MarketTick> ringBuffer = disruptor.start();

        int totalMessagesToReceive = 10_000;
        int droppedMessages = 0;

        System.out.println("Network Thread: Receiving a burst of 10,000 messages...");
        long startTime = System.currentTimeMillis();

        // 3. The FAST Producer (Network Ingest Thread)
        for (int i = 0; i < totalMessagesToReceive; i++) {
            
            try {
                // THE CRITICAL DIFFERENCE:
                // tryNext() does NOT block. If the buffer is full, it throws an exception instantly.
                long sequence = ringBuffer.tryNext(); 
                
                try {
                    MarketTick tick = ringBuffer.get(sequence);
                    tick.price = 15000 + i;
                } finally {
                    ringBuffer.publish(sequence);
                }

            } catch (InsufficientCapacityException e) {
                // BACKPRESSURE DETECTED!
                // The slow consumer hasn't cleared space in the Ring Buffer yet.
                // We drop the market data tick so we can immediately get back to reading the socket.
                droppedMessages++;
            }
        }

        long endTime = System.currentTimeMillis();

        System.out.println("Network Thread: Finished processing TCP burst in " + (endTime - startTime) + " ms.");
        System.out.println("Total Network Messages Arrived: " + totalMessagesToReceive);
        System.out.println("Messages Successfully Queued:   " + (totalMessagesToReceive - droppedMessages));
        System.out.println("Messages DROPPED (Shed Load):   " + droppedMessages);
        
        System.out.println("\nWaiting a few seconds for the slow consumer to finish the queue...");
        Thread.sleep(2000); 
        
        System.out.println("Slow Consumer: Processed " + slowConsumer.processedCount + " messages total.");
        disruptor.shutdown();
    }
}
