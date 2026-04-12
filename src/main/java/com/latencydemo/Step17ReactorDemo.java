package com.latencydemo;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/*
// mvn clean compile
// mvn exec:java "-Dexec.mainClass=com.latencydemo.Step17ReactorDemo"
 */


public class Step17ReactorDemo {

    public static final short MSG_MARKET_DATA = 101;
    public static final short MSG_ORDER_REQ = 201;
    public static final short MSG_ORDER_ACK = 202;
    public static final int PORT = 9003;

    // We keep a list of active clients so we can broadcast Market Data to all of them
    private static final List<SocketChannel> activeClients = new CopyOnWriteArrayList<>();

    // ==========================================
    // 1. THE EXCHANGE SERVER (Reactor Pattern)
    // ==========================================
    public static void startReactorServer() {
        // SERVER THREAD 1: The NIO Event Loop (Reads & Accepts)
        Thread eventLoop = new Thread(() -> {
            try (Selector selector = Selector.open();
                 ServerSocketChannel serverSocket = ServerSocketChannel.open()) {

                serverSocket.bind(new InetSocketAddress("localhost", PORT));
                serverSocket.configureBlocking(false);
                
                // Register the server socket to listen for NEW connections (OP_ACCEPT)
                //You are handing a "call button" to the client. You are telling the OS, "Let me know when this specific socket actually has bytes sitting in the receive buffer."
                serverSocket.register(selector, SelectionKey.OP_ACCEPT);
                System.out.println("Server: Event Loop started. Listening on port " + PORT);

                ByteBuffer ackMsg = ByteBuffer.allocateDirect(16);
                long nextOrderId = 1000L;

                while (!Thread.currentThread().isInterrupted()) {
                    // This blocks until AT LEAST ONE socket (out of 100+) has activity
                    // Your thread goes to sleep. It uses zero CPU. It tells the Operating System, "Wake me up the exact nanosecond any of my 100 registered clients presses their button."
                    selector.select(); 

                    Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
                    while (keys.hasNext()) {
                        SelectionKey key = keys.next();
                        keys.remove(); // Must remove the key after processing!

                        if (!key.isValid()) continue;

                        if (key.isAcceptable()) {
                            // A new client is trying to connect!
                            SocketChannel client = serverSocket.accept();
                            client.configureBlocking(false);
                            
                            // Every client gets their own dedicated receive buffer attached to their key
                            ByteBuffer clientBuffer = ByteBuffer.allocateDirect(1024);
                            client.register(selector, SelectionKey.OP_READ, clientBuffer);
                            
                            activeClients.add(client);
                        } 
                        else if (key.isReadable()) {
                            // An existing client sent us an order!
                            SocketChannel client = (SocketChannel) key.channel();
                            ByteBuffer buffer = (ByteBuffer) key.attachment();

                            try {
                                int bytesRead = client.read(buffer);
                                if (bytesRead == -1) {
                                    // Client disconnected
                                    key.cancel();
                                    client.close();
                                    activeClients.remove(client);
                                    continue;
                                }
                                if (bytesRead == 0) {
                                    continue;
                                }

                                buffer.flip();
                                while (buffer.remaining() >= 2) {
                                    buffer.mark();
                                    short msgLength = buffer.getShort();
                                    if (buffer.remaining() < msgLength - 2) {
                                        buffer.reset();
                                        break;
                                    }
                                    short templateId = buffer.getShort();
                                    if (templateId == MSG_ORDER_REQ) {
                                        buffer.getLong();
                                        buffer.getInt(); // size

                                        // Send ACK immediately back to THIS specific client
                                        ackMsg.clear();
                                        ackMsg.putShort((short) 12).putShort(MSG_ORDER_ACK).putLong(nextOrderId++);
                                        ackMsg.flip();
                                        client.write(ackMsg);
                                    } else {
                                        buffer.position(buffer.position() + msgLength - 4);
                                    }
                                }
                                buffer.compact();
                            } catch (IOException e) {
                                key.cancel();
                                client.close();
                                activeClients.remove(client);
                            }
                        }
                    }
                }
            } catch (IOException e) {
                e.printStackTrace();
            }
        }, "server-event-loop");
        eventLoop.setDaemon(true);
        eventLoop.start();

        // SERVER THREAD 2: The Market Data Broadcaster
        Thread mdThread = new Thread(() -> {
            ByteBuffer mdMsg = ByteBuffer.allocateDirect(16);
            long price = 15000L;
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    Thread.sleep(100); // Publish a tick every 100ms
                    mdMsg.clear();
                    mdMsg.putShort((short) 16).putShort(MSG_MARKET_DATA).putLong(price++).putInt(100);
                    mdMsg.flip();

                    // Fan-out: Write the same buffer to every connected client
                    for (SocketChannel client : activeClients) {
                        if (client.isOpen()) {
                            mdMsg.rewind(); // Reset buffer position for the next client
                            client.write(mdMsg);
                        }
                    }
                }
            } catch (Exception e) {}
        }, "server-md-broadcaster");
        mdThread.setDaemon(true);
        mdThread.start();
    }

    // ==========================================
    // 2. THE 100 CLIENTS SIMULATOR
    // ==========================================
    public static void main(String[] args) throws Exception {
        System.out.println("=== Step 17: NIO Reactor (100 Multiplexed Clients) ===\n");

        startReactorServer();
        Thread.sleep(1000);

        int numClients = 100;
        AtomicInteger totalAcksReceived = new AtomicInteger(0);
        AtomicInteger totalTicksReceived = new AtomicInteger(0);

        // We will ALSO use a Reactor Pattern for the clients! 
        // 1 Thread managing 100 client connections simultaneously.
        Thread clientFleetThread = new Thread(() -> {
            try (Selector clientSelector = Selector.open()) {
                
                // Connect 100 clients
                for (int i = 0; i < numClients; i++) {
                    SocketChannel client = SocketChannel.open();
                    client.configureBlocking(false);
                    client.connect(new InetSocketAddress("localhost", PORT));
                    client.register(clientSelector, SelectionKey.OP_CONNECT | SelectionKey.OP_READ, ByteBuffer.allocateDirect(1024));
                }
                System.out.println("Started connecting " + numClients + " clients...");

                ByteBuffer orderMsg = ByteBuffer.allocateDirect(16);

                while (!Thread.currentThread().isInterrupted()) {
                    clientSelector.select();
                    
                    Iterator<SelectionKey> keys = clientSelector.selectedKeys().iterator();
                    while (keys.hasNext()) {
                        SelectionKey key = keys.next();
                        keys.remove();

                        if (!key.isValid()) continue;

                        SocketChannel channel = (SocketChannel) key.channel();

                        if (key.isConnectable()) {
                            if (channel.finishConnect()) {
                                key.interestOps(SelectionKey.OP_READ);
                                // Once connected, blast 10 orders to the server
                                for (int i = 0; i < 10; i++) {
                                    orderMsg.clear();
                                    orderMsg.putShort((short) 16).putShort(MSG_ORDER_REQ).putLong(15000L).putInt(100);
                                    orderMsg.flip();
                                    channel.write(orderMsg);
                                }
                            }
                        } 
                        else if (key.isReadable()) {
                            ByteBuffer buffer = (ByteBuffer) key.attachment();
                            int read = channel.read(buffer);
                            if (read > 0) {
                                buffer.flip();
                                while (buffer.remaining() >= 12) { // 12 bytes min for ACK, 16 for MD
                                    buffer.mark();
                                    short len = buffer.getShort();
                                    if (buffer.remaining() < len - 2) {
                                        buffer.reset();
                                        break;
                                    }
                                    short templateId = buffer.getShort();
                                    
                                    if (templateId == MSG_MARKET_DATA) {
                                        buffer.getLong(); buffer.getInt(); // consume
                                        totalTicksReceived.incrementAndGet();
                                    } else if (templateId == MSG_ORDER_ACK) {
                                        buffer.getLong(); // consume
                                        totalAcksReceived.incrementAndGet();
                                    }
                                }
                                buffer.compact();
                            }
                        }
                    }
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        clientFleetThread.start();

        // Let the simulation run for 3 seconds
        Thread.sleep(3000);
        clientFleetThread.interrupt();

        System.out.println("\n--- Simulation Complete ---");
        System.out.println("Total Clients Connected: " + activeClients.size());
        System.out.println("Total Orders Acknowledged by Server: " + totalAcksReceived.get() + " (Expected: " + (numClients * 10) + ")");
        System.out.println("Total Market Data Ticks Received across fleet: " + totalTicksReceived.get());
        
        System.exit(0);
    }
}


