package com.latencydemo;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;

import java.nio.ByteBuffer;

// mvn clean compile
// mvn clean package
// mvn exec:exec -Dexec.executable="java" -Dexec.args="-XX:+UnlockExperimentalVMOptions -XX:+UseEpsilonGC -Xms128m -Xmx128m -classpath %classpath com.latencydemo.Step9EpsilonGCDemo"

// This demo intentionally disables JVM garbage collection using EpsilonGC (-XX:+UseEpsilonGC),
// allocates a small heap (128MB), and hammers the system with 1 billion messages.
// The goal: Illustrate what happens if you exceed heap capacity with no GC to save you.
// Modern zero-GC or low-allocation architectures (like Disruptor + direct buffers) can survive this test.
// If allocation rate spikes (e.g., due to String/boxing/object churn), the JVM will crash with OOME quickly.

public class Step9EpsilonGCDemo {

    public static class TradeEvent {
        public long price;
    }

    public static class TradeEventHandler implements EventHandler<TradeEvent> {
        private long totalTradedValue = 0;
        private long messagesProcessed = 0;

        @Override
        public void onEvent(TradeEvent event, long sequence, boolean endOfBatch) {
            totalTradedValue += event.price;
            messagesProcessed++;

            if (messagesProcessed % 100_000_000 == 0) {
                System.out.println("Consumer: Processed " + messagesProcessed + 
                                   " trades. Running Total: " + totalTradedValue);
            }
        }
    }

    public static void main(String[] args) {
        System.out.println("Starting 1 BILLION Message Epsilon GC Stress Test...\n");

        Disruptor<TradeEvent> disruptor = new Disruptor<>(
                TradeEvent::new, 1024, DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE, new YieldingWaitStrategy()
        );

        disruptor.handleEventsWith(new TradeEventHandler());
        RingBuffer<TradeEvent> ringBuffer = disruptor.start();

        ByteBuffer directBuffer = ByteBuffer.allocateDirect(1024);
        byte[] mockPacket = "AAPL,15050,100\n".getBytes();
        
        // 1 BILLION MESSAGES
        long totalMessages = 1_000_000_000L; 

        long startTime = System.nanoTime();

        for (long i = 0; i < totalMessages; i++) {
            directBuffer.clear();
            directBuffer.put(mockPacket);

            long price = 0;
            int offset = 5;
            while (true) {
                byte b = directBuffer.get(offset);
                if (b == ',') break;
                price = (price * 10) + (b - '0');
                offset++;
            }

            long sequence = ringBuffer.next();
            try {
                TradeEvent event = ringBuffer.get(sequence);
                event.price = price;
                
                // UNCOMMENT THE LINE BELOW TO SEE EPSILON GC CRASH THE PROGRAM!
                // String accidentalGarbage = new String("Oops!"); 
                //System.out.println("Accidental Garbage: " + accidentalGarbage);
                
            } finally {
                ringBuffer.publish(sequence);
            }
        }

        long endTime = System.nanoTime();
        long durationMs = (endTime - startTime) / 1_000_000;

        System.out.println("\nSUCCESS! Processed 1 Billion messages without a single GC pause.");
        System.out.println("Total Time: " + durationMs + " ms");
        
        disruptor.shutdown();
    }
}