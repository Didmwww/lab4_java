package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

public class ThreadPoolTelemetryAggregator implements NetworkTelemetryAggregator, AutoCloseable {

    private final ReplicaTelemetryClient client;
    private final ExecutorService executorService;
    private final boolean ownsExecutor;

    public ThreadPoolTelemetryAggregator() {
        this(new ReplicaTelemetryClient(), 10);
    }

    public ThreadPoolTelemetryAggregator(ReplicaTelemetryClient client, int poolSize) {
        this.client = client;
        AtomicInteger threadCounter = new AtomicInteger(1);
        this.executorService = Executors.newFixedThreadPool(poolSize, r -> {
            Thread t = new Thread(r, "platform-telemetry-" + threadCounter.getAndIncrement());
            t.setDaemon(true);
            return t;
        });
        this.ownsExecutor = true;
    }

    public ThreadPoolTelemetryAggregator(ReplicaTelemetryClient client, ExecutorService executorService) {
        this.client = client;
        this.executorService = executorService;
        this.ownsExecutor = false;
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        ReplicaTelemetryClient.validateQuery(query);
        long startNanos = System.nanoTime();

        ExecutorCompletionService<SensorPing> completionService = new ExecutorCompletionService<>(executorService);
        List<Future<SensorPing>> futures = ReplicaTelemetryClient.REPLICA_NODES.stream()
                .map(replica -> completionService.submit((Callable<SensorPing>) () -> client.queryReplica(replica, query)))
                .toList();

        SensorPing fastestPing = null;
        RuntimeException lastError = null;

        try {
            for (int i = 0; i < futures.size(); i++) {
                try {
                    Future<SensorPing> completed = completionService.take();
                    fastestPing = completed.get();
                    break;
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    lastError = (cause instanceof RuntimeException re) ? re : new RuntimeException(cause);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for replica response", e);
        } finally {
            for (Future<SensorPing> future : futures) {
                if (!future.isDone()) {
                    future.cancel(true);
                }
            }
        }

        if (fastestPing == null) {
            throw (lastError != null) ? lastError : new RuntimeException("All replicas failed to respond");
        }

        long totalLatencyMs = (System.nanoTime() - startNanos) / 1_000_000L;
        return new TelemetryReport(
                "TRACE-IOT-" + UUID.randomUUID(),
                query,
                fastestPing,
                totalLatencyMs
        );
    }

    @Override
    public void close() {
        if (ownsExecutor) {
            executorService.shutdownNow();
        }
    }
}