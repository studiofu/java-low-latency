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


// mvn clean compile
// mvn exec:java "-Dexec.mainClass=com.latencydemo.Step14BidirectionalDemo"

public class Step14BidirectionalDemo {

    // ==========================================
    // 1. THE PROTOCOL DEFINITIONS
    // ==========================================
    public static final short MSG_MARKET_DATA = 101;
    public static final short MSG_ORDER_REQ   = 201;
    public static final short MSG_ORDER_ACK   = 202;

    public static class RawNetworkEvent {
        public final ByteBuffer payload = ByteBuffer.allocateDirect(128);
        public int length;
    }

    // ==========================================
    // 2. THE CONSUMER (Client-side logic)
    // ==========================================
    // This is the actual logic processed on the client side. 
    // It should NOT be placed directly in the socket channel loop,
    // as running business logic there would slow down network processing.
    
    public static class GatewayHandler implements EventHandler<RawNetworkEvent> {
        @Override
        public void onEvent(RawNetworkEvent event, long sequence, boolean endOfBatch) {
            ByteBuffer buffer = event.payload;
            short templateId = buffer.getShort(2); // Skip length prefix

            if (templateId == MSG_MARKET_DATA) {
                long price = buffer.getLong(4);
                System.out.println("-> [PUSH] Market Data tick: " + price);
            } 
            else if (templateId == MSG_ORDER_ACK) {
                long orderId = buffer.getLong(4);
                System.out.println("-> [RESPONSE] Server Acknowledged Order ID: " + orderId);
            }
        }
    }

    // ==========================================
    // 3. THE EXCHANGE SERVER
    // ==========================================
    public static void startExchangeServer() {
        Thread serverThread = new Thread(() -> {
            try (ServerSocketChannel serverSocket = ServerSocketChannel.open()) {
                serverSocket.bind(new InetSocketAddress("localhost", 9001));
                System.out.println("Server: Listening for traders on port 9001...");
                
                SocketChannel clientChannel = serverSocket.accept();
                clientChannel.configureBlocking(false);
                System.out.println("Server: Trader connected!");

                // SERVER THREAD 1: Async Market Data Pusher
                Thread pusherThread = new Thread(() -> {
                    try {
                        ByteBuffer mdMsg = ByteBuffer.allocateDirect(16);
                        mdMsg.putShort((short) 16).putShort(MSG_MARKET_DATA).putLong(15000L).putInt(100);
                        
                        while (!Thread.currentThread().isInterrupted()) {
                            mdMsg.rewind();
                            clientChannel.write(mdMsg);
                            Thread.sleep(500); // Push data every 500ms
                        }
                    } catch (Exception e) {}
                });
                pusherThread.setDaemon(true);
                pusherThread.start();

                // SERVER THREAD 2: Read Client Requests & Send Responses
                ByteBuffer receiveBuffer = ByteBuffer.allocateDirect(1024);
                ByteBuffer ackMsg = ByteBuffer.allocateDirect(16);
                long nextOrderId = 1000;

                while (true) {
                    int bytesRead = clientChannel.read(receiveBuffer);
                    if (bytesRead > 0) {
                        receiveBuffer.flip();
                        // Assume complete message for simple demo
                        short length = receiveBuffer.getShort();
                        short templateId = receiveBuffer.getShort();

                        if (templateId == MSG_ORDER_REQ) {
                            long price = receiveBuffer.getLong();
                            System.out.println("Server: Received NEW ORDER at price " + price);

                            // Send ACK immediately back to client
                            ackMsg.clear();
                            ackMsg.putShort((short) 12);         // Length
                            ackMsg.putShort(MSG_ORDER_ACK);      // Template ID
                            ackMsg.putLong(nextOrderId++);       // Generated Order ID
                            ackMsg.flip();
                            
                            clientChannel.write(ackMsg);
                        }
                        receiveBuffer.compact();
                    }
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        serverThread.setDaemon(true);
        serverThread.start();
    }

    // ==========================================
    // 4. THE HFT CLIENT
    // ==========================================
    public static void main(String[] args) throws Exception {
        startExchangeServer();
        Thread.sleep(1000); // Wait for server to start

        // Setup Disruptor
        Disruptor<RawNetworkEvent> disruptor = new Disruptor<>(
                RawNetworkEvent::new, 1024, DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE, new YieldingWaitStrategy());
        disruptor.handleEventsWith(new GatewayHandler());
        RingBuffer<RawNetworkEvent> ringBuffer = disruptor.start();

        // Connect to Server
        SocketChannel socketChannel = SocketChannel.open();
        socketChannel.configureBlocking(false);
        socketChannel.connect(new InetSocketAddress("localhost", 9001));

        while (!socketChannel.finishConnect()) {
            Thread.onSpinWait();
        }
        System.out.println("Client: Connected to Exchange.");

        // CLIENT THREAD 1: Network Receiver (Reads Responses AND Async Pushes)
        Thread readerThread = new Thread(() -> {
            ByteBuffer receiveBuffer = ByteBuffer.allocateDirect(8192);
            try {
                while (true) {
                    int bytesRead = socketChannel.read(receiveBuffer);
                    if (bytesRead > 0) {
                        receiveBuffer.flip();
                        while (receiveBuffer.remaining() >= 2) {
                            receiveBuffer.mark();
                            short msgLength = receiveBuffer.getShort();
                            
                            if (receiveBuffer.remaining() >= msgLength - 2) {
                                long sequence = ringBuffer.next();
                                try {
                                    RawNetworkEvent event = ringBuffer.get(sequence);
                                    event.payload.clear();
                                    receiveBuffer.reset();
                                    int oldLimit = receiveBuffer.limit();
                                    receiveBuffer.limit(receiveBuffer.position() + msgLength);
                                    
                                    event.payload.put(receiveBuffer);
                                    event.length = msgLength;
                                    
                                    receiveBuffer.limit(oldLimit);
                                } finally {
                                    // publish the event to the ring buffer
                                    // so the reader thread will not be blocked
                                    ringBuffer.publish(sequence);
                                }
                            } else {
                                receiveBuffer.reset();
                                break;
                            }
                        }
                        receiveBuffer.compact();
                    }
                }
            } catch (Exception e) {}
        });
        readerThread.setDaemon(true);
        readerThread.start();

        // CLIENT THREAD 2: Network Writer (Sends Requests)
        ByteBuffer orderBuffer = ByteBuffer.allocateDirect(16);
        long currentPrice = 15000L;

        for (int i = 0; i < 5; i++) {
            Thread.sleep(2000); // Wait a bit between trades
            
            System.out.println("\n<- [REQUEST] Client sending New Order at price: " + currentPrice);
            
            orderBuffer.clear();
            orderBuffer.putShort((short) 16);     // Length
            orderBuffer.putShort(MSG_ORDER_REQ);  // Template ID
            orderBuffer.putLong(currentPrice);    // Price
            orderBuffer.putInt(100);              // Size
            orderBuffer.flip();

            // Write straight to the socket!
            socketChannel.write(orderBuffer);
            currentPrice += 10;
        }

        Thread.sleep(1000); // Wait to receive final ACKs
        System.out.println("Disconnecting.");
        disruptor.shutdown();
    }
}