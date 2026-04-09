package com.latencydemo;

import org.openjdk.jmh.annotations.*;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;



/*
 This class demonstrates a naive and allocation-heavy approach to trade processing for benchmarking and educational purposes.

 Steps in the processTrade() benchmark:
   1. Splits the incoming trade message String (e.g., "AAPL,150.50,100") to extract trade data.
      - This split operation allocates a new String array and new String objects for each message.
   2. Parses those Strings into wrapper objects (Double, Long), which result in new object allocations.
   3. Constructs a Trade object representing the trade's domain model, causing further object instantiation.
   4. Performs lookup and math on the volumeMap (Map<String, Double>) using getOrDefault, and stores the volume mapped by symbol.
   5. Updates the map with the volume, which may allocate new Map.Entry and autobox Double instances due to Java's boxed number types.
 
 This implementation intentionally neglects allocation-avoidance techniques to highlight the GC pressure and overhead in naive, idiomatic Java Object-Oriented code.

 Use this benchmark as a baseline for further optimizations in subsequent steps, gradually reducing allocations and latency.
*/


@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class Step1NaiveBenchmark {

    // A standard, clean Object-Oriented representation of a Trade
    public static class Trade {
        private String symbol;
        private Double price;
        private Long size;

        public Trade(String symbol, Double price, Long size) {
            this.symbol = symbol;
            this.price = price;
            this.size = size;
        }

        public String getSymbol() { return symbol; }
        public Double getPrice() { return price; }
        public Long getSize() { return size; }
    }

    // State variables
    private Map<String, Double> volumeMap = new HashMap<>();
    private String incomingMessage = "AAPL,150.50,100";

    @Benchmark
    public void processTrade() {
        // 1. String splitting (Creates a new String array and new String objects)
        String[] parts = incomingMessage.split(",");

        // 2. Parsing into wrapper classes (Creates new Double and Long objects)
        String symbol = parts[0];
        Double price = Double.valueOf(parts[1]);
        Long size = Long.valueOf(parts[2]);

        // 3. Domain object creation (Creates a new Trade object)
        Trade trade = new Trade(symbol, price, size);

        // 4. Map lookup and autoboxing math
        Double currentVolume = volumeMap.getOrDefault(trade.getSymbol(), 0.0D);
        Double tradeValue = trade.getPrice() * trade.getSize();
        
        // 5. Updating the map (Creates new Map.Entry objects under the hood)
        volumeMap.put(trade.getSymbol(), currentVolume + tradeValue);
    }
}