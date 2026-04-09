# low-latency-demo


## Required Package

This project uses [OpenJDK JMH (Java Microbenchmark Harness)](https://openjdk.org/projects/code-tools/jmh/) for benchmarking. The necessary dependencies are:
- `org.openjdk.jmh:jmh-core`
- `org.openjdk.jmh:jmh-generator-annprocess`

These dependencies are already specified in the `pom.xml`. No additional packages are required beyond a Java 17+ JDK and Maven.

## Setting Up the Maven Project

1. **Install Java 17 or newer:**  
   Ensure you have JDK 17+ installed. You can check your version with:
   ```bash
   java -version
   ```

2. **Install Maven:**  
   If you don't have Maven, download it from [https://maven.apache.org/download.cgi](https://maven.apache.org/download.cgi) and follow the installation instructions.

3. **Clone or copy this repository to your workspace.**

4. **Build the project:**  
   In the root directory (where `pom.xml` is located), run:
   ```bash
   mvn clean package
   ```
   This will download dependencies and produce a `target/benchmarks.jar` file that can be run with JMH.

5. **Run the Benchmarks:**  
   Execute the benchmarks using:
   ```bash
   java -jar target/benchmarks.jar
   ```
   Optionally, you can run specific benchmarks or add profilers (see below in the README for examples).

You are now set up to experiment, edit, and run your own microbenchmarks!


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