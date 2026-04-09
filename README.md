# low-latency-demo

## Build

```bash
mvn clean package
```

## Run benchmarks

```bash
java -jar target/benchmarks.jar
```


Run it with the GC profiler enabled:

java -jar target/benchmarks.jar Step1NaiveBenchmark -prof gc

alloc.rate.norm is the byte allocated for every operation.

so in each second, 2629 MB of trash is created.

```
Benchmark                                            Mode  Cnt     Score    Error   Units
Step1NaiveBenchmark.processTrade                     avgt    5   113.157 ±  1.635   ns/op
Step1NaiveBenchmark.processTrade:gc.alloc.rate       avgt    5  2629.248 ± 37.781  MB/sec
Step1NaiveBenchmark.processTrade:gc.alloc.rate.norm  avgt    5   312.001 ±  0.001    B/op
Step1NaiveBenchmark.processTrade:gc.count            avgt    5    88.000           counts
Step1NaiveBenchmark.processTrade:gc.time             avgt    5    21.000               ms
```

java -jar target/benchmarks.jar Step2ZeroAllocationBenchmark -prof gc



```
Benchmark                                                     Mode  Cnt   Score    Error   Units
Step2ZeroAllocationBenchmark.processTrade                     avgt    5   5.658 ±  0.014   ns/op
Step2ZeroAllocationBenchmark.processTrade:gc.alloc.rate       avgt    5   0.007 ±  0.001  MB/sec
Step2ZeroAllocationBenchmark.processTrade:gc.alloc.rate.norm  avgt    5  ≈ 10⁻⁴             B/op
Step2ZeroAllocationBenchmark.processTrade:gc.count            avgt    5     ≈ 0           counts
```