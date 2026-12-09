package ua.kpi.comsys.vthreads;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

public class PerformanceBenchmarkMain {

    private static final int WARMUP_REQUESTS = 1_000;
    private static final int BENCHMARK_REQUESTS = 10_000;
    private static final int PLATFORM_POOL_SIZE = 10;

    private static final List<String> DEVICES = List.of("DEV-IOT01", "DEV-IOT02", "DEV-SENSOR99", "DEV-NODE42");
    private static final List<String> METRICS = List.of("TEMPERATURE", "HUMIDITY", "PRESSURE", "VOLTAGE");

    public record BenchmarkMetrics(
            String approachName,
            long totalTimeMs,
            double throughputOpsPerSec,
            double p50Ms,
            double p95Ms,
            double p99Ms,
            int peakPlatformThreads,
            long heapUsedMb
    ) {
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== Load Benchmark: IoT Telemetry Aggregator (V=1) ===");
        System.out.printf("Java Version: %s | Warm-up: %d requests | Execution: %d concurrent requests%n%n",
                System.getProperty("java.version"), WARMUP_REQUESTS, BENCHMARK_REQUESTS);

        ReplicaTelemetryClient client = new ReplicaTelemetryClient(100, 600);
        List<BenchmarkMetrics> results = new ArrayList<>();

        try (ThreadPoolTelemetryAggregator threadPoolAggregator =
                     new ThreadPoolTelemetryAggregator(client, PLATFORM_POOL_SIZE)) {
            results.add(runScenario("1. ThreadPool (fixed=10)", threadPoolAggregator));
        }

        System.gc();
        Thread.sleep(300);

        try (CompletableFutureTelemetryAggregator cfAggregator =
                     new CompletableFutureTelemetryAggregator(client, PLATFORM_POOL_SIZE)) {
            results.add(runScenario("2. CompletableFuture (pool=10)", cfAggregator));
        }

        System.gc();
        Thread.sleep(300);

        VirtualThreadTelemetryAggregator vThreadAggregator = new VirtualThreadTelemetryAggregator(client);
        results.add(runScenario("3. Virtual Threads (per-task)", vThreadAggregator));

        printComparisonReport(results);
    }

    private static BenchmarkMetrics runScenario(String name, NetworkTelemetryAggregator aggregator) throws Exception {
        System.out.println("Running scenario: " + name + " ...");

        // 1. Warm-up Phase (1 000 requests)
        executeBatch(aggregator, WARMUP_REQUESTS);

        System.gc();
        Thread.sleep(200);

        ThreadMXBean threadMXBean = ManagementFactory.getThreadMXBean();
        threadMXBean.resetPeakThreadCount();

        // 2. Execution Phase (10 000 parallel requests)
        long startTotalNanos = System.nanoTime();
        long[] latenciesNanos = executeBatch(aggregator, BENCHMARK_REQUESTS);
        long totalElapsedNanos = System.nanoTime() - startTotalNanos;

        // 3. Metrics collection
        int peakThreads = threadMXBean.getPeakThreadCount();
        long heapUsedBytes = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
        long heapUsedMb = heapUsedBytes / (1024 * 1024);

        Arrays.sort(latenciesNanos);
        double p50Ms = latenciesNanos[(int) (BENCHMARK_REQUESTS * 0.50)] / 1_000_000.0;
        double p95Ms = latenciesNanos[(int) (BENCHMARK_REQUESTS * 0.95)] / 1_000_000.0;
        double p99Ms = latenciesNanos[(int) (BENCHMARK_REQUESTS * 0.99)] / 1_000_000.0;

        long totalTimeMs = totalElapsedNanos / 1_000_000L;
        double throughput = BENCHMARK_REQUESTS / (totalElapsedNanos / 1_000_000_000.0);

        System.out.printf("Completed %s in %d ms (Throughput: %.2f ops/sec, Peak OS Threads: %d)%n%n",
                name, totalTimeMs, throughput, peakThreads);

        return new BenchmarkMetrics(
                name,
                totalTimeMs,
                throughput,
                p50Ms,
                p95Ms,
                p99Ms,
                peakThreads,
                heapUsedMb
        );
    }

    private static long[] executeBatch(NetworkTelemetryAggregator aggregator, int requestCount) throws Exception {
        long[] latencies = new long[requestCount];
        List<SensorQuery> queries = generateQueries(requestCount);

        try (ExecutorService clientDriver = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<Long>> tasks = new ArrayList<>(requestCount);
            for (int i = 0; i < requestCount; i++) {
                final SensorQuery query = queries.get(i);
                tasks.add(() -> {
                    long t0 = System.nanoTime();
                    TelemetryReport report = aggregator.fetchFastestMetric(query);
                    if (report == null || report.fastestPing() == null) {
                        throw new IllegalStateException("Empty telemetry report");
                    }
                    return System.nanoTime() - t0;
                });
            }

            List<Future<Long>> futures = clientDriver.invokeAll(tasks);
            for (int i = 0; i < requestCount; i++) {
                latencies[i] = futures.get(i).get();
            }
        }
        return latencies;
    }

    private static List<SensorQuery> generateQueries(int count) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        List<SensorQuery> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String dev = DEVICES.get(rnd.nextInt(DEVICES.size()));
            String metric = METRICS.get(rnd.nextInt(METRICS.size()));
            list.add(new SensorQuery(dev, metric));
        }
        return list;
    }

    private static void printComparisonReport(List<BenchmarkMetrics> results) {
        System.out.println("================================================================================================================");
        System.out.printf("%-32s | %10s | %12s | %9s | %9s | %9s | %12s | %9s%n",
                "Approach", "Total (ms)", "Throughput", "p50 (ms)", "p95 (ms)", "p99 (ms)", "Peak Threads", "Heap (MB)");
        System.out.println("----------------------------------------------------------------------------------------------------------------");
        for (BenchmarkMetrics m : results) {
            System.out.printf("%-32s | %10d | %9.1f/s | %9.1f | %9.1f | %9.1f | %12d | %9d%n",
                    m.approachName(),
                    m.totalTimeMs(),
                    m.throughputOpsPerSec(),
                    m.p50Ms(),
                    m.p95Ms(),
                    m.p99Ms(),
                    m.peakPlatformThreads(),
                    m.heapUsedMb());
        }
        System.out.println("================================================================================================================");
    }
}