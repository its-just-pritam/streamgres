package com.streamlite.broker.platform;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;

/**
 * Per-tenant latency and refusal metrics behind the console's Performance page
 * ({@link PerformanceService}). The timers publish histogram buckets so Prometheus can compute
 * percentiles for one tenant with {@code histogram_quantile}; the HTTP and gRPC timers Spring
 * records are not tagged by tenant, so they cannot.
 */
public final class PerformanceMetrics {

    /** Produce requests ({@code POST /user/{tenantId}/ingest/{topic}}), tagged {@code user} and {@code outcome} (success, failure). */
    public static final String INGEST_DURATION = "streamgres.ingest.duration";
    /** One {@code listen} heartbeat's read of a partition, tagged {@code user}. */
    public static final String READ_DURATION = "streamgres.consumer.read.duration";
    /** Consumer calls the broker turned away, tagged {@code user} and {@code reason}. */
    public static final String REFUSED = "streamgres.consumer.refused";

    /** {@code listen} ended because the session is unknown, expired, reassigned or another tenant's. */
    public static final String LISTEN_UNKNOWN_SESSION = "listen_unknown_session";
    /** {@code listen} ended because reading the partition failed. */
    public static final String READ_FAILED = "read_failed";
    /** {@code ack} answered {@code connected=false}. */
    public static final String ACK_REFUSED = "ack_refused";
    /** {@code pulse} answered {@code connected=false}. */
    public static final String PULSE_REFUSED = "pulse_refused";

    /** Tenant label used when a refused call carries no tenant (gRPC auth turned off). */
    public static final String UNKNOWN_TENANT = "unknown";
    /**
     * Topic label when the topic is unknown or not yet proven to exist: a call with an unknown session, or a
     * failed produce request to a topic that has never been produced to. Keeps made-up topic names from
     * creating new series.
     */
    public static final String NO_TOPIC = "none";

    private PerformanceMetrics() {
    }

    /**
     * The produce-request timer. A failure is labelled with its topic only if that topic has had a
     * successful produce (so it exists); otherwise with {@link #NO_TOPIC}.
     */
    public static Timer ingestTimer(MeterRegistry registry, String tenantId, String topic, boolean success) {
        String topicTag = success || registry.find(INGEST_DURATION)
                .tags("user", tenantId, "topic", topic, "outcome", "success").timer() != null ? topic : NO_TOPIC;
        return histogram(Timer.builder(INGEST_DURATION)
                .description("Produce requests, from the controller to the committed write")
                .tag("user", tenantId)
                .tag("topic", topicTag)
                .tag("outcome", success ? "success" : "failure"))
                .register(registry);
    }

    public static Timer readTimer(MeterRegistry registry, String tenantId, String topic) {
        return histogram(Timer.builder(READ_DURATION)
                .description("Reading one batch for a listen heartbeat")
                .tag("user", tenantId)
                .tag("topic", topic))
                .register(registry);
    }

    /** Counts a refused call; {@code topic} is null when the call's session is unknown. */
    public static void refused(MeterRegistry registry, String tenantId, String topic, String reason) {
        refusedCounter(registry, tenantId, topic, reason).increment();
    }

    /**
     * Registers a tenant's failure and refusal series at zero, so the first real one is counted.
     * Prometheus computes {@code increase} from samples it has seen: a counter that first appears at 1
     * would make its first event invisible. Cheap to call repeatedly: registering an existing meter is a lookup.
     */
    public static void prepare(MeterRegistry registry, String tenantId, String topic) {
        ingestTimer(registry, tenantId, topic, false);
        ingestTimer(registry, tenantId, NO_TOPIC, false);
        for (String reason : new String[]{LISTEN_UNKNOWN_SESSION, ACK_REFUSED, PULSE_REFUSED})
            refusedCounter(registry, tenantId, null, reason);
        for (String reason : new String[]{READ_FAILED, ACK_REFUSED})
            refusedCounter(registry, tenantId, topic, reason);
    }

    private static Counter refusedCounter(MeterRegistry registry, String tenantId, String topic, String reason) {
        return Counter.builder(REFUSED)
                .description("Consumer calls refused: unknown sessions, failed reads, refused acks and pulses")
                .tag("user", tenantId == null || tenantId.isBlank() ? UNKNOWN_TENANT : tenantId)
                .tag("topic", topic == null || topic.isBlank() ? NO_TOPIC : topic)
                .tag("reason", reason)
                .register(registry);
    }

    /** Buckets from 1 ms to 10 s: enough resolution for percentiles without hundreds of series per tenant. */
    private static Timer.Builder histogram(Timer.Builder builder) {
        return builder.publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofSeconds(10));
    }
}
