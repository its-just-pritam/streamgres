package com.streamlite.broker.platform;

import com.streamlite.broker.platform.dto.PlatformDtos.Performance;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Runs {@link PerformanceService} against a stub Prometheus that records the queries it gets. */
class PerformanceServiceTest {

    private HttpServer prometheus;
    private final List<String> queries = new CopyOnWriteArrayList<>();

    @BeforeEach
    void startStub() throws Exception {
        prometheus = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        prometheus.createContext("/api/v1/", exchange -> {
            String raw = exchange.getRequestURI().getRawQuery();
            String query = URLDecoder.decode(raw.replaceAll(".*?query=([^&]*).*", "$1"), StandardCharsets.UTF_8);
            queries.add(query);
            String body = exchange.getRequestURI().getPath().endsWith("query_range")
                    // Two points, the second NaN as Prometheus answers for a percentile without traffic
                    ? "{\"status\":\"success\",\"data\":{\"resultType\":\"matrix\",\"result\":[{\"metric\":{},\"values\":[[100,\"4.5\"],[130,\"NaN\"]]}]}}"
                    : "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{},\"value\":[130,\"42\"]}]}}";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        prometheus.start();
    }

    @AfterEach
    void stopStub() {
        prometheus.stop(0);
    }

    private PerformanceService service() {
        return new PerformanceService("http://127.0.0.1:" + prometheus.getAddress().getPort() + "/", Duration.ofSeconds(2));
    }

    @Test
    void tenantQueriesAreAllScopedToTheTenantAndBrokerHealthIsLeftOut() {
        Performance p = service().performance("acme", "1h", null);

        assertThat(p.available()).isTrue();
        assertThat(p.broker()).isNull();
        assertThat(queries).isNotEmpty().allSatisfy(q -> assertThat(q).contains("user=\"acme\""));
        assertThat(queries).noneMatch(q -> q.contains("jvm_") || q.contains("hikaricp_") || q.contains("process_cpu"));
    }

    @Test
    void seriesSkipNaNAndScalarsAreRead() {
        Performance p = service().performance("acme", "15m", null);

        assertThat(p.stepSeconds()).isEqualTo(15);
        assertThat(p.produced()).singleElement().satisfies(pt -> assertThat(pt).containsExactly(100, 4.5));
        assertThat(p.producedTotal()).isEqualTo(42);
        assertThat(p.errors()).hasSize(4).allSatisfy(e -> assertThat(e.total()).isEqualTo(42));
    }

    @Test
    void adminAlsoGetsBrokerHealth() {
        Performance p = service().performance(PerformanceService.ADMIN_TENANT, "6h", null);

        assertThat(p.broker()).isNotNull();
        assertThat(p.broker().heapMax()).isEqualTo(42);
        assertThat(p.broker().cpu()).hasSize(1);
    }

    @Test
    void tenantIdIsEscapedInsideTheLabelMatcher() {
        service().performance("a\"} or vector(1) #", "1h", null);

        assertThat(queries).allSatisfy(q -> assertThat(q).contains("user=\"a\\\"} or vector(1) #\""));
    }

    @Test
    void unconfiguredOrUnreachablePrometheusIsReportedNotThrown() {
        assertThat(new PerformanceService("", Duration.ofSeconds(1)).performance("acme", "1h", null).available()).isFalse();

        prometheus.stop(0);
        Performance down = service().performance("acme", "1h", null);
        assertThat(down.available()).isFalse();
        assertThat(down.message()).contains("did not answer");
    }

    @Test
    void topicFilterNarrowsEveryTenantQueryAndDropsUnknownSessionRefusals() {
        Performance p = service().performance("acme", "1h", "orders");

        assertThat(p.topic()).isEqualTo("orders");
        assertThat(queries).allSatisfy(q -> assertThat(q).contains("user=\"acme\",topic=\"orders\""));
        assertThat(p.errors()).extracting(e -> e.key()).doesNotContain(PerformanceMetrics.LISTEN_UNKNOWN_SESSION).hasSize(3);
    }

    @Test
    void failedProduceKeepsAMadeUpTopicOutOfTheLabels() {
        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();

        assertThat(PerformanceMetrics.ingestTimer(registry, "acme", "no-such-topic", false).getId().getTag("topic"))
                .isEqualTo(PerformanceMetrics.NO_TOPIC);
        PerformanceMetrics.ingestTimer(registry, "acme", "orders", true);
        assertThat(PerformanceMetrics.ingestTimer(registry, "acme", "orders", false).getId().getTag("topic")).isEqualTo("orders");
    }

    @Test
    void unknownRangeIsRejected() {
        assertThatThrownBy(() -> service().performance("acme", "2d", null)).isInstanceOf(IllegalArgumentException.class);
    }
}
