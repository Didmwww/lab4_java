package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class CompletableFutureTelemetryAggregator implements NetworkTelemetryAggregator, AutoCloseable {

    private final ReplicaTelemetryClient client;
    private final ExecutorService executorService;
    private final boolean ownsExecutor;

    public CompletableFutureTelemetryAggregator() {
        this(new ReplicaTelemetryClient(), 10);
    }

    public CompletableFutureTelemetryAggregator(ReplicaTelemetryClient client, int poolSize) {
        this.client = client;
        AtomicInteger threadCounter = new AtomicInteger(1);
        this.executorService = Executors.newFixedThreadPool(poolSize, r -> {
            Thread t = new Thread(r, "cf-telemetry-" + threadCounter.getAndIncrement());
            t.setDaemon(true);
            return t;
        });
        this.ownsExecutor = true;
    }

    public CompletableFutureTelemetryAggregator(ReplicaTelemetryClient client, ExecutorService executorService) {
        this.client = client;
        this.executorService = executorService;
        this.ownsExecutor = false;
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        ReplicaTelemetryClient.validateQuery(query);
        long startNanos = System.nanoTime();

        List<AtomicReference<Thread>> workerThreads = List.of(
                new AtomicReference<>(),
                new AtomicReference<>(),
                new AtomicReference<>()
        );

        List<CompletableFuture<SensorPing>> futures = new java.util.ArrayList<>(3);
        for (int i = 0; i < ReplicaTelemetryClient.REPLICA_NODES.size(); i++) {
            final String replica = ReplicaTelemetryClient.REPLICA_NODES.get(i);
            final AtomicReference<Thread> threadRef = workerThreads.get(i);

            CompletableFuture<SensorPing> cf = CompletableFuture.supplyAsync(() -> {
                threadRef.set(Thread.currentThread());
                try {
                    return client.queryReplica(replica, query);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new CompletionException(e);
                } finally {
                    threadRef.set(null);
                }
            }, executorService);

            futures.add(cf);
        }

        CompletableFuture<Object> anyOfFuture = CompletableFuture.anyOf(futures.toArray(new CompletableFuture[0]));
        SensorPing fastestPing;
        try {
            fastestPing = (SensorPing) anyOfFuture.join();
        } catch (CompletionException e) {
            Throwable cause = e.getCause();
            throw (cause instanceof RuntimeException re) ? re : new RuntimeException(cause);
        } finally {
            for (int i = 0; i < futures.size(); i++) {
                CompletableFuture<SensorPing> cf = futures.get(i);
                if (!cf.isDone()) {
                    cf.cancel(true);
                    Thread running = workerThreads.get(i).get();
                    if (running != null) {
                        running.interrupt();
                    }
                }
            }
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