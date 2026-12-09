package ua.kpi.comsys.vthreads;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;

public class ReplicaTelemetryClient {

    public static final List<String> REPLICA_NODES = List.of("Replica-A", "Replica-B", "Replica-C");

    private static final Pattern DEVICE_ID_PATTERN = Pattern.compile("^DEV-[A-Z0-9]{4,8}$");
    private static final Set<String> VALID_METRIC_TYPES = Set.of(
            "TEMPERATURE",
            "HUMIDITY",
            "PRESSURE",
            "VOLTAGE"
    );

    private final int minDelayMs;
    private final int maxDelayMs;

    public ReplicaTelemetryClient() {
        this(100, 600);
    }

    public ReplicaTelemetryClient(int minDelayMs, int maxDelayMs) {
        if (minDelayMs < 0 || maxDelayMs < minDelayMs) {
            throw new IllegalArgumentException("Invalid delay range");
        }
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    public static void validateQuery(SensorQuery query) {
        if (query == null) {
            throw new IllegalArgumentException("SensorQuery cannot be null");
        }
        if (query.deviceId() == null || !DEVICE_ID_PATTERN.matcher(query.deviceId()).matches()) {
            throw new IllegalArgumentException(
                    "Invalid deviceId: must match pattern DEV-[A-Z0-9]{4,8}, got: " + query.deviceId()
            );
        }
        if (query.metricType() == null || !VALID_METRIC_TYPES.contains(query.metricType())) {
            throw new IllegalArgumentException(
                    "Invalid metricType: must be one of " + VALID_METRIC_TYPES + ", got: " + query.metricType()
            );
        }
    }

    public SensorPing queryReplica(String replicaNode, SensorQuery query) throws InterruptedException {
        int delay = (minDelayMs == maxDelayMs)
                ? minDelayMs
                : ThreadLocalRandom.current().nextInt(minDelayMs, maxDelayMs + 1);
        if (delay > 0) {
            Thread.sleep(delay);
        }
        double value = generateMetricValue(query.metricType());
        return new SensorPing(query.deviceId(), replicaNode, value, Instant.now());
    }

    public static double generateMetricValue(String metricType) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        return switch (metricType) {
            case "TEMPERATURE" -> rnd.nextDouble(-40.0, 85.0);
            case "HUMIDITY" -> rnd.nextDouble(0.0, 100.0);
            case "PRESSURE" -> rnd.nextDouble(900.0, 1100.0);
            case "VOLTAGE" -> rnd.nextDouble(3.0, 24.0);
            default -> throw new IllegalArgumentException("Unsupported metricType: " + metricType);
        };
    }
}