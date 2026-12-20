package com.streamlite.broker.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamlite.broker.platform.dto.PlatformDtos.BrokerHealth;
import com.streamlite.broker.platform.dto.PlatformDtos.Performance;
import com.streamlite.broker.platform.dto.PlatformDtos.RefusalStat;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Builds the console's Performance page from Prometheus, which already scrapes the broker and keeps the history.
 *
 * Every query is fixed here, with the tenant filled in by the broker, so a tenant can only read its own
 * series; the browser never talks to Prometheus. The {@code ADMIN} tenant additionally gets whole-broker
 * health (CPU, heap, database connections, open gRPC calls), which covers every tenant. When
 * {@code streamgres.prometheus.url} is blank or Prometheus does not answer, the page is reported as
 * unavailable rather than failing.
 */
@Slf4j
@Service
public class PerformanceService {

    /** The tenant that sees whole-broker health. */
    static final String ADMIN_TENANT = "ADMIN";

    /** A time range the page offers, with the step that gives it about 60 to 150 points. */
    enum Range {
        M15("15m", 900, 15), H1("1h", 3600, 30), H6("6h", 21_600, 180), H24("24h", 86_400, 600);

        final String key;
        final long seconds;
        final long step;

        Range(String key, long seconds, long step) {
            this.key = key;
            this.seconds = seconds;
            this.step = step;
        }

        /** Rate window: two steps, at least a minute, so every point covers several scrapes. */
        String window() {
            return Math.max(60, 2 * step) + "s";
        }

        static Range of(String key) {
            for (Range r : values()) if (r.key.equals(key)) return r;
            throw new IllegalArgumentException("range must be one of 15m, 1h, 6h, 24h");
        }
    }

    private final String baseUrl;
    private final HttpClient http;
    private final ObjectMapper json = new ObjectMapper();
    private final Duration timeout;

    public PerformanceService(@Value("${streamgres.prometheus.url:}") String baseUrl,
                              @Value("${streamgres.prometheus.timeout:5s}") Duration timeout) {
        this.baseUrl = baseUrl == null ? "" : baseUrl.replaceAll("/+$", "");
        this.timeout = timeout;
        this.http = HttpClient.newBuilder().connectTimeout(timeout).build();
    }

    /**
     * The tenant's throughput, latency, lag and refusals over {@code rangeKey} (15m, 1h, 6h or 24h), plus
     * broker health for {@code ADMIN}. With {@code topic}, every tenant series is narrowed to that topic, and
     * refusals of calls with an unknown session are left out: they cannot be tied to a topic.
     *
     * @param topic a topic the tenant owns, or null for all topics (the caller checks it exists)
     * @throws IllegalArgumentException for an unknown range
     */
    public Performance performance(String tenantId, String rangeKey, String topic) {
        boolean byTopic = topic != null && !topic.isBlank();
        Range range = Range.of(rangeKey);
        if (baseUrl.isBlank())
            return Performance.unavailable(range.key, range.step, topic,
                    "Prometheus is not configured. Set streamgres.prometheus.url (PROMETHEUS_URL) to show this page.");

        String u = "user=\"" + label(tenantId) + "\"" + (byTopic ? ",topic=\"" + label(topic) + "\"" : "");
        String w = range.window();
        long now = System.currentTimeMillis() / 1000;
        long end = now - now % range.step;   // aligned, so successive refreshes reuse the same sample times
        long start = end - range.seconds;
        String r = range.seconds + "s";
        String step = range.step + "s";

        Map<String, CompletableFuture<JsonNode>> q = new LinkedHashMap<>();
        java.util.function.BiConsumer<String, String> series = (k, promql) -> q.put(k, rangeQuery(promql, start, end, range.step));
        java.util.function.BiConsumer<String, String> scalar = (k, promql) -> q.put(k, instantQuery(promql, end));

        series.accept("produced", "sum(rate(streamgres_messages_ingested_total{" + u + "}[" + w + "])) or vector(0)");
        series.accept("delivered", "sum(rate(streamgres_messages_delivered_total{" + u + "}[" + w + "])) or vector(0)");
        series.accept("lag", "sum(streamgres_consumer_group_lag_messages{" + u + "}) or vector(0)");
        for (String p : List.of("50", "95", "99")) {
            series.accept("ingestP" + p, quantile(p, "streamgres_ingest_duration_seconds_bucket{" + u + ",outcome=\"success\"}", w));
            series.accept("readP" + p, quantile(p, "streamgres_consumer_read_duration_seconds_bucket{" + u + "}", w));
        }
        scalar.accept("producedTotal", "sum(increase(streamgres_messages_ingested_total{" + u + "}[" + r + "])) or vector(0)");
        scalar.accept("producedPrevious", "sum(increase(streamgres_messages_ingested_total{" + u + "}[" + r + "] offset " + r + ")) or vector(0)");

        Map<String, String[]> refusals = new LinkedHashMap<>();
        refusals.put("produce_failed", new String[]{"Failed produce requests",
                "streamgres_ingest_duration_seconds_count{" + u + ",outcome=\"failure\"}"});
        if (!byTopic)
            refusals.put(PerformanceMetrics.LISTEN_UNKNOWN_SESSION, new String[]{"listen ended: unknown or expired session",
                    "streamgres_consumer_refused_total{" + u + ",reason=\"" + PerformanceMetrics.LISTEN_UNKNOWN_SESSION + "\"}"});
        refusals.put(PerformanceMetrics.READ_FAILED, new String[]{"Failed reads",
                "streamgres_consumer_refused_total{" + u + ",reason=\"" + PerformanceMetrics.READ_FAILED + "\"}"});
        refusals.put("ack_or_pulse_refused", new String[]{"Refused acks and pulses (connected=false)",
                "streamgres_consumer_refused_total{" + u + ",reason=~\"" + PerformanceMetrics.ACK_REFUSED + "|" + PerformanceMetrics.PULSE_REFUSED + "\"}"});
        refusals.forEach((k, v) -> {
            series.accept("err." + k, "sum(increase(" + v[1] + "[" + step + "])) or vector(0)");
            scalar.accept("errTotal." + k, "sum(increase(" + v[1] + "[" + r + "])) or vector(0)");
        });

        boolean admin = ADMIN_TENANT.equals(tenantId);
        if (admin) {
            series.accept("cpu", "max(process_cpu_usage) * 100");
            series.accept("heapUsed", "sum(jvm_memory_used_bytes{area=\"heap\"})");
            series.accept("dbActive", "sum(hikaricp_connections_active)");
            series.accept("grpcOpen", "sum(grpc_server_active_seconds_count) or vector(0)");
            scalar.accept("heapMax", "sum(jvm_memory_max_bytes{area=\"heap\"} > 0)");
            scalar.accept("dbMax", "sum(hikaricp_connections_max)");
            scalar.accept("dbPending", "sum(hikaricp_connections_pending)");
            scalar.accept("acquireMs", "1000 * sum(rate(hikaricp_connections_acquire_seconds_sum[5m])) / clamp_min(sum(rate(hikaricp_connections_acquire_seconds_count[5m])), 1e-9)");
            scalar.accept("cores", "max(system_cpu_count)");
        }

        Map<String, JsonNode> results = new LinkedHashMap<>();
        try {
            CompletableFuture.allOf(q.values().toArray(CompletableFuture[]::new))
                    .get(timeout.toMillis() * 2, TimeUnit.MILLISECONDS);
            q.forEach((k, f) -> results.put(k, f.join()));
        } catch (Exception e) {
            log.warn("Prometheus did not answer the Performance queries: {}", e.toString());
            return Performance.unavailable(range.key, range.step, topic,
                    "Prometheus did not answer. The Performance page reads its history from Prometheus; check that it is running.");
        }

        List<RefusalStat> errors = new ArrayList<>();
        refusals.forEach((k, v) -> errors.add(new RefusalStat(k, v[0],
                value(results.get("errTotal." + k)), points(results.get("err." + k)))));

        BrokerHealth broker = !admin ? null : new BrokerHealth(
                points(results.get("cpu")), value(results.get("cores")),
                points(results.get("heapUsed")), value(results.get("heapMax")),
                points(results.get("dbActive")), value(results.get("dbMax")), value(results.get("dbPending")),
                value(results.get("acquireMs")), points(results.get("grpcOpen")));

        return new Performance(range.key, range.step, true, null, byTopic ? topic : null,
                points(results.get("produced")), points(results.get("delivered")), points(results.get("lag")),
                points(results.get("ingestP50")), points(results.get("ingestP95")), points(results.get("ingestP99")),
                points(results.get("readP50")), points(results.get("readP95")), points(results.get("readP99")),
                value(results.get("producedTotal")), value(results.get("producedPrevious")),
                errors, broker);
    }

    /** A percentile in milliseconds from a histogram's buckets, for one tenant. */
    private static String quantile(String percent, String buckets, String window) {
        return "1000 * histogram_quantile(0." + percent + ", sum by (le) (rate(" + buckets + "[" + window + "])))";
    }

    /** Escapes a value for a double-quoted PromQL label matcher. */
    static String label(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    private CompletableFuture<JsonNode> rangeQuery(String promql, long start, long end, long step) {
        return get("/api/v1/query_range?query=" + enc(promql) + "&start=" + start + "&end=" + end + "&step=" + step, promql);
    }

    private CompletableFuture<JsonNode> instantQuery(String promql, long time) {
        return get("/api/v1/query?query=" + enc(promql) + "&time=" + time, promql);
    }

    /** One query. Transport failures fail the page; a query Prometheus rejects only empties its own series. */
    private CompletableFuture<JsonNode> get(String pathAndQuery, String promql) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + pathAndQuery)).timeout(timeout).GET().build();
        return http.sendAsync(request, HttpResponse.BodyHandlers.ofString()).thenApply(response -> {
            try {
                JsonNode body = json.readTree(response.body());
                if (response.statusCode() != 200 || !"success".equals(body.path("status").asText())) {
                    log.warn("Prometheus refused query {}: {}", promql, body.path("error").asText(response.body()));
                    return null;
                }
                return body.path("data").path("result");
            } catch (Exception e) {
                log.warn("Unreadable Prometheus answer for {}: {}", promql, e.toString());
                return null;
            }
        });
    }

    /** The first series of a range result as [epoch seconds, value] pairs, skipping NaN (no traffic). */
    static List<double[]> points(JsonNode result) {
        List<double[]> out = new ArrayList<>();
        if (result == null || !result.isArray() || result.isEmpty()) return out;
        for (JsonNode pair : result.get(0).path("values")) {
            double v = parse(pair.get(1).asText());
            if (Double.isFinite(v)) out.add(new double[]{pair.get(0).asDouble(), v});
        }
        return out;
    }

    /** The first sample of an instant result, or 0 when there is none or it is NaN. */
    static double value(JsonNode result) {
        if (result == null || !result.isArray() || result.isEmpty()) return 0;
        double v = parse(result.get(0).path("value").get(1).asText());
        return Double.isFinite(v) ? v : 0;
    }

    private static double parse(String s) {
        try {
            return Double.parseDouble(s);
        } catch (NumberFormatException e) {
            return Double.NaN;
        }
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }
}
