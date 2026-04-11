package com.latencydemo;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

// mvn clean compile
// mvn exec:java "-Dexec.mainClass=com.latencydemo.Step16NetworkBackpressureDemo"

/**
 * Step 14 (TCP + framing + Disruptor) + Step 15 (bounded ring + tryNext) + socket write backpressure.
 * <p>
 * Inbound: the IO thread must never block on {@link RingBuffer#next()}; if the business handler is slow
 * and the ring is full, we shed load with {@link RingBuffer#tryNext()} and still skip the bytes in the
 * parse buffer so the kernel receive path keeps making progress.
 * <p>
 * Outbound: non-blocking {@link SocketChannel#write(ByteBuffer)} may write zero or partial bytes when the
 * send buffer is full; we finish the flush with {@link SelectionKey#OP_WRITE} on a {@link Selector}.
 */
public class Step16NetworkBackpressureDemo {

    public static final short MSG_MARKET_DATA = 101;
    public static final short MSG_ORDER_REQ = 201;
    public static final short MSG_ORDER_ACK = 202;

    public static final int PORT = 9002;
    /** Small ring so the server flood quickly exceeds consumer throughput. */
    public static final int RING_BUFFER_SIZE = 32;

    public static class RawNetworkEvent {
        public final ByteBuffer payload = ByteBuffer.allocateDirect(128);
        public int length;
    }

    // The GatewayHandler class below is the downstream business logic processor for inbound events.
    // It increments a counter for MARKET_DATA message events and simulates a slow handler with Thread.sleep(1).
    // If tryNext() is used by the network thread and the buffer is full, load is shed upstream,
    // but the handler's processing is always decoupled from fast inbound socket reads.
    public static class GatewayHandler implements EventHandler<RawNetworkEvent> {
        private final AtomicLong processedMarketData;

        GatewayHandler(AtomicLong processedMarketData) {
            this.processedMarketData = processedMarketData;
        }

        @Override
        public void onEvent(RawNetworkEvent event, long sequence, boolean endOfBatch) throws Exception {
            // Slow downstream: if we used ringBuffer.next() on the network thread, this would block ingestion.
            Thread.sleep(1);
            ByteBuffer buffer = event.payload;
            short templateId = buffer.getShort(2);
            if (templateId == MSG_MARKET_DATA) {
                processedMarketData.incrementAndGet();
            }
        }
    }

    /**
     * Drain {@code buf} on a non-blocking channel; when {@link SocketChannel#write(ByteBuffer)} returns 0,
     * wait until the socket is writable again.
     */
    static void writeFully(SocketChannel channel, Selector writeSelector, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {

            // n is the number of bytes written to the channel
            int n = channel.write(buf);

            // if no bytes were written, wait until the socket is writable again
            if (n == 0) {
                SelectionKey key = channel.register(writeSelector, SelectionKey.OP_WRITE);
                writeSelector.select();
                Iterator<SelectionKey> it = writeSelector.selectedKeys().iterator();
                while (it.hasNext()) {
                    it.next();
                    it.remove();
                }
                key.interestOps(0);
            }
        }
    }

    static void startExchangeServer(AtomicLong serverMdSent) {
        Thread serverThread = new Thread(() -> {
            try (ServerSocketChannel serverSocket = ServerSocketChannel.open()) {
                serverSocket.bind(new InetSocketAddress("localhost", PORT));
                System.out.println("Server: listening on port " + PORT + " ...");
                SocketChannel clientChannel = serverSocket.accept();
                clientChannel.configureBlocking(false);
                System.out.println("Server: client connected.");

                Thread floodThread = new Thread(() -> {
                    // open a selector to listen for write events                    
                    try (Selector writeSel = Selector.open()) {
                        ByteBuffer mdMsg = ByteBuffer.allocateDirect(16);
                        for (int i = 0; i < 20_000 && !Thread.currentThread().isInterrupted(); i++) {
                            
                            // clear the buffer to make it ready for writing
                            mdMsg.clear();
                            
                            // write the data to the buffer
                            mdMsg.putShort((short) 16).putShort(MSG_MARKET_DATA).putLong(15_000L + i).putInt(100);
                            
                            // flip the buffer to make it ready for writing
                            mdMsg.flip();

                            // write the data to the channel
                            writeFully(clientChannel, writeSel, mdMsg);
                            serverMdSent.incrementAndGet();
                        }
                        System.out.println("Server: finished market-data flood (" + serverMdSent.get() + " ticks).");
                    } catch (IOException e) {
                        e.printStackTrace();
                    }
                }, "md-flood");
                floodThread.setDaemon(true);
                floodThread.start();

                // open a selector to listen for read events
                try (Selector writeSel = Selector.open()) {

                    ByteBuffer receiveBuffer = ByteBuffer.allocateDirect(8192);
                    ByteBuffer ackMsg = ByteBuffer.allocateDirect(16);
                    long nextOrderId = 1000L;

                    while (!Thread.currentThread().isInterrupted()) {
                        // read the data from the channel
                        int bytesRead = clientChannel.read(receiveBuffer);
                        if (bytesRead == -1) {
                            break;
                        }
                        if (bytesRead > 0) {
                            // flip the buffer to make it ready for reading
                            receiveBuffer.flip();
                            while (receiveBuffer.remaining() >= 2) {
                                // mark the current position in the buffer
                                receiveBuffer.mark();
                                // get the length of the message
                                short msgLength = receiveBuffer.getShort();

                                if (receiveBuffer.remaining() < msgLength - 2) {
                                    receiveBuffer.reset();
                                    break;
                                }
                                short templateId = receiveBuffer.getShort();
                                if (templateId == MSG_ORDER_REQ) {
                                    long price = receiveBuffer.getLong();
                                    receiveBuffer.getInt();
                                    System.out.println("Server: order at price " + price);

                                    ackMsg.clear();
                                    ackMsg.putShort((short) 12);
                                    ackMsg.putShort(MSG_ORDER_ACK);
                                    ackMsg.putLong(nextOrderId++);
                                    ackMsg.flip();
                                    writeFully(clientChannel, writeSel, ackMsg);
                                } else {
                                    // advance the position in the buffer
                                    // so the next message can be read
                                    // -4 is because the message length is 2 bytes and the template id is 2 bytes
                                    receiveBuffer.position(receiveBuffer.position() + msgLength - 4);
                                }
                            }
                            receiveBuffer.compact();
                        } else {
                            Thread.onSpinWait();
                        }
                    }
                }
            } catch (IOException e) {
                e.printStackTrace();
            }
        }, "exchange-server");
        serverThread.setDaemon(true);
        serverThread.start();
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== Step 16: network + Disruptor backpressure + non-blocking write flush ===\n");

        AtomicLong serverMdSent = new AtomicLong();
        startExchangeServer(serverMdSent);
        Thread.sleep(800);

        AtomicLong processedMd = new AtomicLong();
        AtomicLong inboundDropped = new AtomicLong();

        Disruptor<RawNetworkEvent> disruptor = new Disruptor<>(
                RawNetworkEvent::new,
                RING_BUFFER_SIZE,
                DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE,
                new YieldingWaitStrategy());
        disruptor.handleEventsWith(new GatewayHandler(processedMd));
        RingBuffer<RawNetworkEvent> ringBuffer = disruptor.start();

        SocketChannel socketChannel = SocketChannel.open();
        socketChannel.configureBlocking(false);
        socketChannel.connect(new InetSocketAddress("localhost", PORT));
        while (!socketChannel.finishConnect()) {
            Thread.onSpinWait();
        }
        System.out.println("Client: connected.");

        AtomicBoolean running = new AtomicBoolean(true);
        Thread readerThread = new Thread(() -> {
            ByteBuffer receiveBuffer = ByteBuffer.allocateDirect(8192);
            try {
                while (running.get() && !Thread.currentThread().isInterrupted()) {
                    int bytesRead = socketChannel.read(receiveBuffer);
                    if (bytesRead == -1) {
                        break;
                    }
                    if (bytesRead > 0) {
                        receiveBuffer.flip();
                        while (receiveBuffer.remaining() >= 2) {
                            receiveBuffer.mark();
                            short msgLength = receiveBuffer.getShort();
                            if (receiveBuffer.remaining() < msgLength - 2) {
                                receiveBuffer.reset();
                                break;
                            }
                            try {
                                long sequence = ringBuffer.tryNext();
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
                                    ringBuffer.publish(sequence);
                                }
                            } catch (InsufficientCapacityException e) {
                                receiveBuffer.reset();
                                receiveBuffer.position(receiveBuffer.position() + msgLength);
                                inboundDropped.incrementAndGet();
                            }
                        }
                        receiveBuffer.compact();
                    } else {
                        Thread.onSpinWait();
                    }
                }
                       } catch (IOException e) {
                if (running.get()) {
                    e.printStackTrace();
                }
            }
        }, "client-reader");
        readerThread.setDaemon(true);
        readerThread.start();

        try (Selector clientWriteSelector = Selector.open()) {
            ByteBuffer orderBuffer = ByteBuffer.allocateDirect(16);
            long price = 15_000L;
            int orders = 30;
            for (int i = 0; i < orders; i++) {
                orderBuffer.clear();
                orderBuffer.putShort((short) 16);
                orderBuffer.putShort(MSG_ORDER_REQ);
                orderBuffer.putLong(price);
                orderBuffer.putInt(100);
                orderBuffer.flip();
                writeFully(socketChannel, clientWriteSelector, orderBuffer);
                price += 1;
            }
            System.out.println("Client: sent " + orders + " orders (each flushed with OP_WRITE if needed).");
        }

        Thread.sleep(3_000);
        running.set(false);
        readerThread.interrupt();
        socketChannel.close();

        System.out.println("\n--- Summary ---");
        System.out.println("Server MD ticks sent:                    " + serverMdSent.get());
        System.out.println("Client handler processed MD ticks:       " + processedMd.get());
        System.out.println("Client inbound frames shed (ring full):   " + inboundDropped.get());
        System.out.println(
                "Note: shed count is high when the flood outruns the slow handler; socket data was still drained.\n");

        disruptor.shutdown();
    }
}
