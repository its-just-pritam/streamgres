package com.streamlite.broker.platform;

import com.streamlite.broker.platform.PlatformService.MetricsSnapshot;
import com.streamlite.broker.platform.PlatformService.TopicMetrics;
import com.streamlite.broker.platform.dto.PlatformDtos.GroupPartition;
import com.streamlite.broker.platform.dto.PlatformDtos.GroupStatus;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.MultiGauge.Row;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Publishes the streaming state that otherwise only the console computes, as Prometheus gauges:
 * consumer lag per partition, group members and rebalancing, topic size and message count, and
 * live sessions per tenant. Refreshed on a background thread every
 * {@code streamgres.metrics.refresh-seconds} (default 15), so scrapes never touch the database.
 *
 * <p>Gauges are rebuilt from scratch on each refresh: a deleted topic or group drops out of the
 * output instead of reporting its last value forever. Lag and member counts only reflect
 * consumers connected to this broker instance (see {@link PlatformService}).
 */
@Slf4j
@Component
public class StreamMetricsCollector implements DisposableBean {

    private final PlatformService platformService;
    private final long refreshSeconds;
    private final Timer refreshTimer;

    private final MultiGauge consumerLag;
    private final MultiGauge groupLag;
    private final MultiGauge groupMembers;
    private final MultiGauge groupRebalancing;
    private final MultiGauge topicMessages;
    private final MultiGauge topicSize;
    private final MultiGauge topicPartitions;
    private final MultiGauge liveSessions;

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "stream-metrics");
        t.setDaemon(true);
        return t;
    });

    public StreamMetricsCollector(PlatformService platformService, MeterRegistry registry,
                                  @Value("${streamgres.metrics.refresh-seconds:15}") long refreshSeconds) {
        this.platformService = platformService;
        this.refreshSeconds = Math.max(5, refreshSeconds);

        consumerLag = MultiGauge.builder("streamgres.consumer.lag").baseUnit("messages")
                .description("Messages a consumer group has not yet acknowledged, per partition (latest offset minus committed offset)")
                .register(registry);
        groupLag = MultiGauge.builder("streamgres.consumer.group.lag").baseUnit("messages")
                .description("Total unacknowledged messages of a consumer group across its partitions")
                .register(registry);
        groupMembers = MultiGauge.builder("streamgres.consumer.group.members")
                .description("Distinct live instances holding partitions of a consumer group")
                .register(registry);
        groupRebalancing = MultiGauge.builder("streamgres.consumer.group.rebalancing")
                .description("1 while the consumer group is rebalancing, else 0")
                .register(registry);
        topicMessages = MultiGauge.builder("streamgres.topic.messages")
                .description("Messages stored in a topic, across its partitions")
                .register(registry);
        topicSize = MultiGauge.builder("streamgres.topic.size").baseUnit("bytes")
                .description("On-disk size of a topic's partition hypertables")
                .register(registry);
        topicPartitions = MultiGauge.builder("streamgres.topic.partitions")
                .description("Partition count of a topic")
                .register(registry);
        liveSessions = MultiGauge.builder("streamgres.sessions.live")
                .description("Partition assignments with a recent heartbeat, per tenant")
                .register(registry);
        refreshTimer = Timer.builder("streamgres.metrics.refresh")
                .description("Time taken to recompute the streaming gauges")
                .register(registry);
    }

    /** Starts refreshing once the app is ready, so startup never waits on the database. */
    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        executor.scheduleWithFixedDelay(this::refreshSafely, 0, refreshSeconds, TimeUnit.SECONDS);
        log.info("Streaming metrics refresh every {} s", refreshSeconds);
    }

    private void refreshSafely() {
        try {
            refreshTimer.record(this::refresh);
        } catch (Exception e) {
            // Keep the previous values and try again next round; never let the scheduler die
            log.warn("Could not refresh streaming metrics: {}", e.getMessage());
        }
    }

    void refresh() {
        MetricsSnapshot snapshot = platformService.metricsSnapshot();

        List<Row<?>> lag = new ArrayList<>();
        List<Row<?>> groupTotals = new ArrayList<>();
        List<Row<?>> members = new ArrayList<>();
        List<Row<?>> rebalancing = new ArrayList<>();
        List<Row<?>> messages = new ArrayList<>();
        List<Row<?>> sizes = new ArrayList<>();
        List<Row<?>> partitions = new ArrayList<>();

        for (TopicMetrics topic : snapshot.topics()) {
            Tags topicTags = Tags.of("user", topic.tenantId(), "topic", topic.topic());
            messages.add(Row.of(topicTags, topic.messages()));
            sizes.add(Row.of(topicTags, topic.sizeBytes()));
            partitions.add(Row.of(topicTags, topic.partitions()));

            for (GroupStatus group : topic.groups()) {
                Tags groupTags = topicTags.and("consumer_group", group.name());
                groupTotals.add(Row.of(groupTags, group.totalLag()));
                members.add(Row.of(groupTags, group.members()));
                rebalancing.add(Row.of(groupTags, "REBALANCING".equals(group.state()) ? 1 : 0));
                for (GroupPartition p : group.partitions())
                    lag.add(Row.of(groupTags.and("partition", Integer.toString(p.partition())), p.lag()));
            }
        }

        List<Row<?>> sessions = new ArrayList<>();
        snapshot.liveSessionsByTenant().forEach((tenant, count) -> sessions.add(Row.of(Tags.of("user", tenant), count)));

        // overwrite = true: series for deleted topics, groups or tenants disappear
        consumerLag.register(lag, true);
        groupLag.register(groupTotals, true);
        groupMembers.register(members, true);
        groupRebalancing.register(rebalancing, true);
        topicMessages.register(messages, true);
        topicSize.register(sizes, true);
        topicPartitions.register(partitions, true);
        liveSessions.register(sessions, true);
    }

    @Override
    public void destroy() {
        executor.shutdownNow();
    }
}
