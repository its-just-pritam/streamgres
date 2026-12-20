package com.streamlite.broker.consumer.service;

import com.streamlite.broker.consumer.dto.ConsumerState;
import com.streamlite.broker.consumer.dto.session.LiveConsumerGroup;
import com.streamlite.broker.consumer.dto.session.LivePartition;
import com.streamlite.broker.consumer.dto.session.LiveTopic;
import com.streamlite.broker.consumer.dto.session.LiveListener;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static com.streamlite.broker.consumer.ConsumerConnections.*;

/**
 * Expires consumer sessions on a clock, so a consumer that stops heartbeating loses its partitions
 * without waiting for some other instance to join.
 *
 * Every {@code streamgres.sessions.reap-interval-seconds} (default 10) it looks for sessions past
 * {@code lastUpdated + timeout}. For each consumer group holding one, it drops all of the group's
 * sessions, the same reset {@code leave} performs: surviving instances get {@code connected=false}
 * on their next pulse or ack, then {@code join} again and the partitions are rebalanced across the
 * instances that are still alive. A group that is mid-rebalance is skipped and retried on the next
 * sweep, since that rebalance already discards expired instances.
 */
@Slf4j
@Component
public class SessionReaper implements DisposableBean {

    private final long intervalSeconds;

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "session-reaper");
        t.setDaemon(true);
        return t;
    });

    public SessionReaper(@Value("${streamgres.sessions.reap-interval-seconds:10}") long intervalSeconds) {
        this.intervalSeconds = Math.max(1, intervalSeconds);
    }

    @PostConstruct
    void start() {
        executor.scheduleWithFixedDelay(this::safeReap, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
    }

    @Override
    public void destroy() {
        executor.shutdownNow();
    }

    private void safeReap() {
        try {
            reap(OffsetDateTime.now());
        } catch (RuntimeException e) {
            // Never let one bad sweep cancel the schedule
            log.error("Session reaper sweep failed: {}", e.getMessage(), e);
        }
    }

    /** One sweep. Package-private for tests. */
    void reap(OffsetDateTime now) {

        // One expired session per affected group is enough to identify the group
        Map<String, LivePartition> expiredGroups = new HashMap<>();
        activeSessions.values().stream()
                .filter(lp -> lp.isExpired(now))
                .forEach(lp -> expiredGroups.putIfAbsent(groupKey(lp.getUser(), lp.getTopic(), lp.getConsumer()), lp));

        expiredGroups.forEach((key, sample) -> expireGroup(key, sample, now));
    }

    private void expireGroup(String key, LivePartition sample, OffsetDateTime now) {

        // Claim the group atomically; leave it alone if a join or leave is already rewriting it
        ConsumerState[] previous = new ConsumerState[1];
        consumerStateMap.compute(key, (k, state) -> {
            previous[0] = state;
            return state == ConsumerState.REBALANCING ? state : ConsumerState.REBALANCING;
        });
        if (previous[0] == ConsumerState.REBALANCING) return;

        ConsumerState next = previous[0] == null ? ConsumerState.IDLE : previous[0];
        try {
            LiveConsumerGroup group = findGroup(sample);

            // Re-check under the claim: a join may have replaced the sessions since the scan
            boolean stillExpired = group != null && group.getPartitions().values().stream()
                    .anyMatch(lp -> lp.isExpired(now) && activeSessions.containsKey(lp.getSession()));

            if (stillExpired) {
                log.info("Expiring sessions of group={} on topic={}: a member stopped heartbeating, forcing a rebalance",
                        sample.getConsumer(), sample.getTopic());
                dropGroupSessions(group);
                next = ConsumerState.IDLE;
            } else {
                // No group tree behind it, or the group was rebalanced since the scan:
                // the expired session is stale either way, so just forget it
                activeSessions.remove(sample.getSession(), sample);
            }
        } finally {
            consumerStateMap.put(key, next);
        }
    }

    private static LiveConsumerGroup findGroup(LivePartition lp) {
        LiveListener liveListener = activeListeners.get(lp.getUser());
        if (liveListener == null) return null;
        LiveTopic liveTopic = liveListener.getTopics().get(lp.getTopic());
        if (liveTopic == null) return null;
        return liveTopic.getConsumerGroups().get(lp.getConsumer());
    }
}
