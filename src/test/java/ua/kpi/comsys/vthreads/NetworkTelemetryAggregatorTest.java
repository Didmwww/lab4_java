package ua.kpi.comsys.vthreads;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class NetworkTelemetryAggregatorTest {

    @Test
    void testValidationRejectsInvalidInputs() {
        List<NetworkTelemetryAggregator> aggregators = List.of(
                new ThreadPoolTelemetryAggregator(),
                new CompletableFutureTelemetryAggregator(),
                new VirtualThreadTelemetryAggregator()
        );

        List<SensorQuery> invalidQueries = List.of(
                new SensorQuery(null, "TEMPERATURE"),
                new SensorQuery("IOT01", "TEMPERATURE"),          // без префікса DEV-
                new SensorQuery("DEV-123", "TEMPERATURE"),        // закороткий (< 4 символів)
                new SensorQuery("DEV-123456789", "TEMPERATURE"),  // задовгий (> 8 символів)
                new SensorQuery("DEV-iot01", "TEMPERATURE"),      // нижній регістр заборонено
                new SensorQuery("DEV-IOT01", null),
                new SensorQuery("DEV-IOT01", "UNKNOWN_METRIC")
        );

        for (NetworkTelemetryAggregator aggregator : aggregators) {
            assertThrows(IllegalArgumentException.class, () -> aggregator.fetchFastestMetric(null));
            for (SensorQuery badQuery : invalidQueries) {
                assertThrows(IllegalArgumentException.class, () -> aggregator.fetchFastestMetric(badQuery),
                        "Expected IllegalArgumentException for query: " + badQuery);
            }
            if (aggregator instanceof AutoCloseable closeable) {
                assertDoesNotThrow(closeable::close);
            }
        }
    }

    @Test
    void testAllThreeAggregatorsReturnValidTelemetryReport() throws Exception {
        ReplicaTelemetryClient fastClient = new ReplicaTelemetryClient(20, 60);
        List<SensorQuery> validQueries = List.of(
                new SensorQuery("DEV-IOT01", "TEMPERATURE"),
                new SensorQuery("DEV-SENSOR99", "HUMIDITY"),
                new SensorQuery("DEV-ABCD", "PRESSURE"),
                new SensorQuery("DEV-12345678", "VOLTAGE")
        );

        try (ThreadPoolTelemetryAggregator tp = new ThreadPoolTelemetryAggregator(fastClient, 6);
             CompletableFutureTelemetryAggregator cf = new CompletableFutureTelemetryAggregator(fastClient, 6)) {

            VirtualThreadTelemetryAggregator vt = new VirtualThreadTelemetryAggregator(fastClient);
            List<NetworkTelemetryAggregator> implementations = List.of(tp, cf, vt);

            for (NetworkTelemetryAggregator impl : implementations) {
                for (SensorQuery query : validQueries) {
                    TelemetryReport report = impl.fetchFastestMetric(query);

                    assertNotNull(report);
                    assertNotNull(report.traceId());
                    assertTrue(report.traceId().startsWith("TRACE-IOT-"));
                    assertEquals(query, report.query());

                    SensorPing ping = report.fastestPing();
                    assertNotNull(ping);
                    assertEquals(query.deviceId(), ping.deviceId());
                    assertTrue(ReplicaTelemetryClient.REPLICA_NODES.contains(ping.replicaNode()));
                    assertNotNull(ping.timestamp());
                    assertTrue(report.totalLatencyMs() >= 0);

                    switch (query.metricType()) {
                        case "TEMPERATURE" -> assertTrue(ping.metricValue() >= -40.0 && ping.metricValue() <= 85.0);
                        case "HUMIDITY" -> assertTrue(ping.metricValue() >= 0.0 && ping.metricValue() <= 100.0);
                        case "PRESSURE" -> assertTrue(ping.metricValue() >= 900.0 && ping.metricValue() <= 1100.0);
                        case "VOLTAGE" -> assertTrue(ping.metricValue() >= 3.0 && ping.metricValue() <= 24.0);
                        default -> fail("Unexpected metricType");
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 1, unit = TimeUnit.SECONDS)
    void testFastestReplicaCancelsSlowReplicas() throws Exception {
        AtomicInteger interruptedCount = new AtomicInteger(0);

        ReplicaTelemetryClient selectiveClient = new ReplicaTelemetryClient() {
            @Override
            public SensorPing queryReplica(String replicaNode, SensorQuery query) throws InterruptedException {
                if ("Replica-B".equals(replicaNode)) {
                    Thread.sleep(25);
                    return new SensorPing(query.deviceId(), replicaNode, 22.5, java.time.Instant.now());
                }
                try {
                    Thread.sleep(5_000); // повільні репліки мають бути негайно скасовані
                } catch (InterruptedException e) {
                    interruptedCount.incrementAndGet();
                    throw e;
                }
                return new SensorPing(query.deviceId(), replicaNode, 99.9, java.time.Instant.now());
            }
        };

        SensorQuery query = new SensorQuery("DEV-IOT01", "TEMPERATURE");

        // 1. Virtual Threads
        VirtualThreadTelemetryAggregator vtAggregator = new VirtualThreadTelemetryAggregator(selectiveClient);
        long t0 = System.nanoTime();
        TelemetryReport vtReport = vtAggregator.fetchFastestMetric(query);
        long vtElapsedMs = (System.nanoTime() - t0) / 1_000_000L;

        assertEquals("Replica-B", vtReport.fastestPing().replicaNode());
        assertTrue(vtElapsedMs < 400, "VirtualThread aggregator took too long: " + vtElapsedMs + " ms");

        // 2. ThreadPoolExecutor
        try (ExecutorService pool = Executors.newFixedThreadPool(4)) {
            ThreadPoolTelemetryAggregator tpAggregator = new ThreadPoolTelemetryAggregator(selectiveClient, pool);
            long t1 = System.nanoTime();
            TelemetryReport tpReport = tpAggregator.fetchFastestMetric(query);
            long tpElapsedMs = (System.nanoTime() - t1) / 1_000_000L;

            assertEquals("Replica-B", tpReport.fastestPing().replicaNode());
            assertTrue(tpElapsedMs < 400, "ThreadPool aggregator took too long: " + tpElapsedMs + " ms");
        }

        // 3. CompletableFuture
        try (ExecutorService pool = Executors.newFixedThreadPool(4)) {
            CompletableFutureTelemetryAggregator cfAggregator =
                    new CompletableFutureTelemetryAggregator(selectiveClient, pool);
            long t2 = System.nanoTime();
            TelemetryReport cfReport = cfAggregator.fetchFastestMetric(query);
            long cfElapsedMs = (System.nanoTime() - t2) / 1_000_000L;

            assertEquals("Replica-B", cfReport.fastestPing().replicaNode());
            assertTrue(cfElapsedMs < 400, "CompletableFuture aggregator took too long: " + cfElapsedMs + " ms");
        }

        Thread.sleep(50);
        assertTrue(interruptedCount.get() >= 4, "Slow replicas should have been interrupted upon fastest completion");
    }
}