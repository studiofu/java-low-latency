package com.latencydemo;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;

//mvn clean compile
//mvn exec:java "-Dexec.mainClass=com.latencydemo.Step13RealNetworkDemo"

public class Step13RealNetworkDemo {

    // ==========================================
    // 1. FLYWEIGHT CLASSES & DECODERS
    // ==========================================
    public static class RawNetworkEvent {
        public final ByteBuffer payload = ByteBuffer.allocateDirect(128);
        public int length;
    }

    public static class TradeDecoder {
        private ByteBuffer buffer;
        public void wrap(ByteBuffer buffer) { this.buffer = buffer; }
        // Offset 4 because: [Length(2)] [TemplateID(2)] [Price(8)] [Size(4)]
        public long getPrice() { return buffer.getLong(4); }
        public int getSize() { return buffer.getInt(12); }
    }

    public static class QuoteDecoder {
        private ByteBuffer buffer;
        public void wrap(ByteBuffer buffer) { this.buffer = buffer; }
        // Offset 4 because: [Length(2)] [TemplateID(2)] [Bid(8)] [Ask(8)]
        public long getBidPrice() { return buffer.getLong(4); }
        public long getAskPrice() { return buffer.getLong(12); }
    }

    public static class MarketDataHandler implements EventHandler<RawNetworkEvent> {
        private final TradeDecoder tradeDecoder = new TradeDecoder();
        private final QuoteDecoder quoteDecoder = new QuoteDecoder();
        private long messageCount = 0;

        @Override
        public void onEvent(RawNetworkEvent event, long sequence, boolean endOfBatch) {
            ByteBuffer buffer = event.payload;
            
            // Read Template ID (starts at byte 2, skipping the Length prefix)
            short templateId = buffer.getShort(2);

            if (templateId == 101) { // TRADE
                tradeDecoder.wrap(buffer);
                long price = tradeDecoder.getPrice();
                int size = tradeDecoder.getSize();
                // processTrade(price, size);
            } else if (templateId == 102) { // QUOTE
                quoteDecoder.wrap(buffer);
                long bid = quoteDecoder.getBidPrice();
                long ask = quoteDecoder.getAskPrice();
                // processQuote(bid, ask);
            }

            messageCount++;
            if (messageCount % 500_000 == 0) {
                System.out.println("Consumer: Processed " + messageCount + " network messages.");
            }
        }
    }

    // ==========================================
    // 2. THE EXCHANGE SERVER (Mock Market Data Generator)
    // ==========================================
    public static void startMockExchangeServer() {
        Thread exchangeThread = new Thread(() -> {
            try (ServerSocketChannel serverSocket = ServerSocketChannel.open()) {
                serverSocket.bind(new InetSocketAddress("localhost", 9000));
                System.out.println("Exchange Server: Listening on port 9000...");
                
                SocketChannel clientChannel = serverSocket.accept();
                System.out.println("Exchange Server: Client connected! Blasting data...");

                // Pre-build a Trade and a Quote to send
                ByteBuffer tradeMsg = ByteBuffer.allocateDirect(16);
                tradeMsg.putShort((short) 16);  // Total Length
                tradeMsg.putShort((short) 101); // Template ID (Trade)
                tradeMsg.putLong(15050L);       // Price
                tradeMsg.putInt(100);           // Size
                tradeMsg.flip();

                ByteBuffer quoteMsg = ByteBuffer.allocateDirect(20);
                quoteMsg.putShort((short) 20);  // Total Length
                quoteMsg.putShort((short) 102); // Template ID (Quote)
                quoteMsg.putLong(15040L);       // Bid
                quoteMsg.putLong(15060L);       // Ask
                quoteMsg.flip();

                // Send 2 Million messages over the actual TCP socket
                for (int i = 0; i < 1_000_000; i++) {
                    clientChannel.write(tradeMsg);
                    tradeMsg.rewind(); // Rewind to send the same buffer again
                    
                    clientChannel.write(quoteMsg);
                    quoteMsg.rewind();
                }
                
                System.out.println("Exchange Server: Finished sending data.");
                clientChannel.close();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        exchangeThread.setDaemon(true);
        exchangeThread.start();
    }

    // ==========================================
    // 3. THE HFT APPLICATION (NIO Client)
    // ==========================================
    public static void main(String[] args) throws Exception {
        System.out.println("Starting Real SocketChannel HFT Engine...\n");

        // 1. Start the remote exchange
        startMockExchangeServer();
        Thread.sleep(1000); // Give the server a second to bind to the port

        // 2. Setup the Disruptor
        Disruptor<RawNetworkEvent> disruptor = new Disruptor<>(
                RawNetworkEvent::new, 1024, DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE, new YieldingWaitStrategy());
        disruptor.handleEventsWith(new MarketDataHandler());
        RingBuffer<RawNetworkEvent> ringBuffer = disruptor.start();

        // 3. Connect to the Exchange via NIO SocketChannel
        SocketChannel socketChannel = SocketChannel.open();
        socketChannel.configureBlocking(false); // Non-blocking!
        socketChannel.connect(new InetSocketAddress("localhost", 9000));

        while (!socketChannel.finishConnect()) {
            Thread.onSpinWait(); // Wait for connection
        }
        System.out.println("HFT Client: Connected to Exchange. Waiting for data...");

        // 4. The Network Ingest Loop (Zero Copy & Zero Allocation)
        ByteBuffer receiveBuffer = ByteBuffer.allocateDirect(8192);
        long startTime = System.nanoTime();

        while (true) {
            int bytesRead = socketChannel.read(receiveBuffer);

            if (bytesRead > 0) {
                receiveBuffer.flip(); // Switch to read mode

                // HANDLE TCP FRAGMENTATION: Loop through the buffer to extract complete messages
                while (receiveBuffer.remaining() >= 2) {
                    receiveBuffer.mark(); // Mark the start of the message
                    
                    short messageLength = receiveBuffer.getShort(); // Read the length prefix
                    
                    if (receiveBuffer.remaining() >= messageLength - 2) {
                        // We have a FULL message! Route it to the Disruptor.
                        long sequence = ringBuffer.next();
                        try {
                            RawNetworkEvent event = ringBuffer.get(sequence);
                            event.payload.clear();
                            
                            // Copy the exact bytes for this message into the Flyweight Event
                            receiveBuffer.reset(); // Go back to the marked start (include length)
                            int oldLimit = receiveBuffer.limit();
                            receiveBuffer.limit(receiveBuffer.position() + messageLength);
                            
                            event.payload.put(receiveBuffer); // Copy bytes
                            event.length = messageLength;
                            
                            receiveBuffer.limit(oldLimit); // Restore limit for the next message
                        } finally {
                            ringBuffer.publish(sequence);
                        }
                    } else {
                        // We have a PARTIAL message. Reset and break to wait for more TCP packets.
                        receiveBuffer.reset();
                        break;
                    }
                }
                
                // Compact pushes leftover unread bytes (fragments) to the front of the buffer
                receiveBuffer.compact(); 
                
            } else if (bytesRead == -1) {
                // Connection closed by server
                break; 
            }
        }

        long endTime = System.nanoTime();
        System.out.println("\nHFT Client: Connection closed. Disconnecting.");
        System.out.println("Total Time: " + ((endTime - startTime) / 1_000_000) + " ms");

        disruptor.shutdown();
    }
}