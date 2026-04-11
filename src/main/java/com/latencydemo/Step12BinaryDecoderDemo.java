package com.latencydemo;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;

import java.nio.ByteBuffer;


// mvn -q compile exec:java "-Dexec.mainClass=com.latencydemo.Step12BinaryDecoderDemo"

// ==========================================
// Step 12: Binary Decoder Demo using Disruptor Pattern
//
// This step demonstrates how ultra-low-latency systems use binary protocols.
// Instead of ASCII parsing (slow, full of branching and memory churn), we parse
// pure binary fields directly using zero allocations. We combine this with
// Disruptor for optimal lock-free messaging.
//
// What happens:
// - Producer receives (or simulates) a binary message (network packet) into a DirectByteBuffer.
// - The buffer is written into a pre-allocated event object inside the Disruptor Ring Buffer.
// - Consumer(s) apply flyweight decoders to read price, size, etc., with no object churn.
//
// This pattern is extremely common in HFT and exchange matching engines,
// where every microsecond counts, and GC pauses are fatal.
//
// Try changing message types and add more fields as an exercise!
//
// Command to run this demo:
// mvn -q compile exec:java "-Dexec.mainClass=com.latencydemo.Step12BinaryDecoderDemo"

// You now possess the exact blueprint used to process high-frequency exchange feeds like NASDAQ ITCH and CME MDP3!
//
// NASDAQ ITCH and CME MDP3 are real-world examples of binary financial market data feed protocols:
//
// - NASDAQ ITCH: An ultra-high-performance binary protocol, used by the NASDAQ stock exchange, delivering every order, add, modify, execute, and cancel event directly in a tightly packed binary format. Every field (timestamps, instrument IDs, prices, sizes, etc.) is at a fixed offset, all 100% binary – no slow string parsing or dynamic memory allocation. This enables participants to process millions of messages per second with microsecond-level latency.
//
// - CME MDP3 (Chicago Mercantile Exchange, Market Data Platform 3.0): CME's fastest binary market data protocol. Like ITCH, MDP3 uses strict binary layouts and minimal message overhead, supporting direct mapping from raw network buffers into application-level fields with no buffering or copy. Used in global futures and derivatives markets where deterministic performance is critical.
//
// Both protocols are designed for maximum throughput and minimal jitter, using techniques demonstrated in this demo—direct ByteBuffer parsing, flyweight pattern, lock-free messaging architectures like Disruptor, and zero-GC processing. By understanding and experimenting with code below, you are seeing the foundations of most of the world’s fastest trading systems.
//


// In ITCH 5.0 (the current version), every single message starts with a 1-byte ASCII character that acts as the Message Type (just like the templateId in our Step 12 switch statement).

// If the byte is 'A', it is an "Add Order" message (36 bytes long).

// If the byte is 'E', it is an "Order Executed" message (31 bytes long).

// If the byte is 'X', it is an "Order Cancelled" message (23 bytes long).





public class Step12BinaryDecoderDemo {

    // ==========================================
    // 1. The Raw Event (Pre-Allocated in Ring Buffer)
    // ==========================================
    public static class RawNetworkEvent {
        // We allocate enough space for our largest possible message.
        // Direct memory simulates a zero-copy network buffer.
        public final ByteBuffer payload = ByteBuffer.allocateDirect(128);
        public int length;
    }

    // ==========================================
    // 2. The Flyweight Decoders (Zero Allocation)
    // ==========================================
    public static class TradeDecoder {
        private ByteBuffer buffer;
        private int offset;

        public void wrap(ByteBuffer buffer, int offset) {
            this.buffer = buffer;
            this.offset = offset;
        }

        // 8 bytes for price starting exactly at 'offset'
        public long getPrice() { return buffer.getLong(offset); }
        
        // 4 bytes for size starting exactly 8 bytes after 'offset'
        public int getSize() { return buffer.getInt(offset + 8); }
    }

    public static class QuoteDecoder {
        private ByteBuffer buffer;
        private int offset;

        public void wrap(ByteBuffer buffer, int offset) {
            this.buffer = buffer;
            this.offset = offset;
        }

        public long getBidPrice() { return buffer.getLong(offset); }
        public long getAskPrice() { return buffer.getLong(offset + 8); }
    }

    // ==========================================
    // 3. The Consumer (Business Logic)
    // ==========================================
    public static class MarketDataHandler implements EventHandler<RawNetworkEvent> {
        
        // Pre-allocate decoders ONCE. Zero garbage created during runtime!
        private final TradeDecoder tradeDecoder = new TradeDecoder();
        private final QuoteDecoder quoteDecoder = new QuoteDecoder();

        private long tradeCount = 0;
        private long quoteCount = 0;

        @Override
        public void onEvent(RawNetworkEvent event, long sequence, boolean endOfBatch) {
            ByteBuffer buffer = event.payload;
            
            // Read the Template ID (Header is the first 2 bytes)
            short templateId = buffer.getShort(0);

            switch (templateId) {
                case 101: // TEMPLATE 101: TRADE
                    // Wrap the decoder starting at index 2 (skipping the header)
                    tradeDecoder.wrap(buffer, 2);
                    
                    // Native memory access!
                    long price = tradeDecoder.getPrice();
                    int size = tradeDecoder.getSize();
                    tradeCount++;
                    break;

                case 102: // TEMPLATE 102: QUOTE
                    quoteDecoder.wrap(buffer, 2);
                    
                    long bid = quoteDecoder.getBidPrice();
                    long ask = quoteDecoder.getAskPrice();
                    quoteCount++;
                    break;
            }

            if ((tradeCount + quoteCount) % 2_000_000 == 0) {
                System.out.println("Consumer: Processed " + tradeCount + " Trades and " + quoteCount + " Quotes.");
            }
        }
    }

    // ==========================================
    // 4. The Main Application
    // ==========================================
    public static void main(String[] args) throws InterruptedException {
        System.out.println("Starting Disruptor + Binary Flyweight Decoder Engine...\n");

        int bufferSize = 1024;

        // Setup the Disruptor
        Disruptor<RawNetworkEvent> disruptor = new Disruptor<>(
                RawNetworkEvent::new, 
                bufferSize,
                DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE, 
                new YieldingWaitStrategy()
        );

        disruptor.handleEventsWith(new MarketDataHandler());
        RingBuffer<RawNetworkEvent> ringBuffer = disruptor.start();

        int totalMessages = 10_000_000;
        long startTime = System.nanoTime();

        // Simulate a network thread receiving raw binary data
        for (int i = 0; i < totalMessages; i++) {
            long sequence = ringBuffer.next();
            try {
                RawNetworkEvent event = ringBuffer.get(sequence);
                ByteBuffer buffer = event.payload;
                buffer.clear(); // Reset pointers for writing

                // SIMULATE NETWORK I/O: 
                // In reality, this would just be channel.read(buffer). 
                // Here, we artificially inject raw binary formats.
                if (i % 2 == 0) {
                    // Inject a TRADE message (Template ID 101)
                    buffer.putShort((short) 101); // Header
                    buffer.putLong(15050L);       // Price
                    buffer.putInt(100);           // Size
                    event.length = 14;
                } else {
                    // Inject a QUOTE message (Template ID 102)
                    buffer.putShort((short) 102); // Header
                    buffer.putLong(15040L);       // Bid
                    buffer.putLong(15060L);       // Ask
                    event.length = 18;
                }
                
            } finally {
                ringBuffer.publish(sequence);
            }
        }

        long endTime = System.nanoTime();
        long durationMs = (endTime - startTime) / 1_000_000;

        System.out.println("\nProducer: Finished routing 10,000,000 polymorphic binary messages.");
        System.out.println("Total Time: " + durationMs + " ms");
        System.out.println("Throughput: " + (totalMessages / durationMs) * 1000 + " messages/sec");

        disruptor.shutdown();
    }
}