package com.latencydemo;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;

import java.nio.ByteBuffer;


// This demo shows how to use the LMAX Disruptor pattern to efficiently pass events (TradeEvent) from a producer
// (simulated network ingest) to a consumer (aggregator) without using locks or creating garbage, achieving
// extremely low-latency and high throughput in Java. Compare with earlier hand-rolled ring buffer steps.

//mvn clean compile
//mvn exec:java -Dexec.mainClass="com.latencydemo.Step8DisruptorDemo"

public class Step8DisruptorDemo {

    // 1. The Event (Flyweight Object - pre-allocated)
    public static class TradeEvent {
        public long price;
    }

    // 2. The Consumer (Business Logic)
    public static class TradeEventHandler implements EventHandler<TradeEvent> {
        private long totalTradedValue = 0;
        private long messagesProcessed = 0;

        @Override
        public void onEvent(TradeEvent event, long sequence, boolean endOfBatch) {
            totalTradedValue += event.price;
            messagesProcessed++;

            if (messagesProcessed % 2_000_000 == 0) {
                System.out.println("Consumer: Processed " + messagesProcessed + 
                                   " trades. Running Total: " + totalTradedValue);
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        System.out.println("Starting LMAX Disruptor Engine...\n");

        int bufferSize = 1024; // Must be a power of 2

        // 3. Initialize the Disruptor
        // We specify ProducerType.SINGLE because we only have one network thread writing.
        // YieldingWaitStrategy is a great balance between extreme low latency and CPU usage.
        Disruptor<TradeEvent> disruptor = new Disruptor<>(
                TradeEvent::new, // Event Factory (Pre-allocates the objects)
                bufferSize,
                DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE, 
                new YieldingWaitStrategy() 
        );

        // Connect the Consumer
        disruptor.handleEventsWith(new TradeEventHandler());

        // Start the Disruptor and get the RingBuffer
        RingBuffer<TradeEvent> ringBuffer = disruptor.start();

        // 4. The Producer (Network Ingest)
        ByteBuffer directBuffer = ByteBuffer.allocateDirect(1024);
        byte[] mockPacket = "AAPL,15050,100\n".getBytes();
        int totalMessages = 10_000_000;

        long startTime = System.nanoTime();

        for (int i = 0; i < totalMessages; i++) {
            // Simulate "network packet read" from OS/NIC layer into our direct ByteBuffer
            // The network card DMA writes directly into our Off-Heap buffer
            directBuffer.clear();
            directBuffer.put(mockPacket);

            // Parse price
            // one by one, we parse the price from the direct buffer.
            long price = 0;
            int offset = 5;
            while (true) {
                byte b = directBuffer.get(offset);
                if (b == ',') break;
                price = (price * 10) + (b - '0');
                offset++;
            }

            // Publish to Disruptor using the Two-Phase Commit protocol
            long sequence = ringBuffer.next();  // Grab the next available slot
            try {
                TradeEvent event = ringBuffer.get(sequence); // Get the pre-allocated object
                event.price = price; // Mutate it
            } finally {
                // Notify the consumer that the event is ready to be processed
                ringBuffer.publish(sequence); // Publish it to the consumer
            }
        }

        long endTime = System.nanoTime();
        long durationMs = (endTime - startTime) / 1_000_000;

        System.out.println("\nProducer: Finished publishing 10,000,000 messages.");
        System.out.println("Total Time: " + durationMs + " ms");
        System.out.println("Throughput: " + (totalMessages / durationMs) * 1000 + " messages/sec");

        // Shut down
        disruptor.shutdown();
    }
}