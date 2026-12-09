package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class VirtualThreadTelemetryAggregator implements NetworkTelemetryAggregator {

    private final ReplicaTelemetryClient client;

    public VirtualThreadTelemetryAggregator() {
        this(new ReplicaTelemetryClient());
    }

    public VirtualThreadTelemetryAggregator(ReplicaTelemetryClient client) {
        this.client = client;
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        ReplicaTelemetryClient.validateQuery(query);
        long startNanos = System.nanoTime();

        SensorPing fastestPing = null;
        RuntimeException lastError = null;

        try (ExecutorService vExecutor = Executors.newVirtualThreadPerTaskExecutor()) {
            ExecutorCompletionService<SensorPing> completionService = new ExecutorCompletionService<>(vExecutor);
            List<Future<SensorPing>> futures = ReplicaTelemetryClient.REPLICA_NODES.stream()
                    .map(replica -> completionService.submit((Callable<SensorPing>) () -> client.queryReplica(replica, query)))
                    .toList();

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
                throw new RuntimeException("Interrupted while waiting for virtual thread replica response", e);
            } finally {
                for (Future<SensorPing> future : futures) {
                    if (!future.isDone()) {
                        future.cancel(true);
                    }
                }
                vExecutor.shutdownNow();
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
}