package com.streamlite.broker.consumer.service;

import com.streamlite.broker.consumer.dto.ConsumerState;
import com.streamlite.broker.consumer.dto.session.LiveConsumerGroup;
import com.streamlite.broker.consumer.dto.session.LivePartition;
import com.streamlite.broker.consumer.dto.session.LiveTopic;
import com.streamlite.broker.consumer.dto.session.LiveListener;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.util.UUID;

import static com.streamlite.broker.consumer.ConsumerConnections.*;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Drives {@link SessionReaper#reap} directly with a fixed clock; the scheduler is never started.
 * The registries in {@link com.streamlite.broker.consumer.ConsumerConnections} are static, so each
 * test starts and ends with them empty.
 */
class SessionReaperTest {

    private static final String USER = "tenant";
    private static final String TOPIC = "orders";
    private static final long TIMEOUT = 300L;

    private final OffsetDateTime now = OffsetDateTime.parse("2026-12-13T12:00:00Z");
    private final SessionReaper reaper = new SessionReaper(10);

    @BeforeEach
    @AfterEach
    void clearRegistries() {
        activeSessions.clear();
        activeListeners.clear();
        consumerStateMap.clear();
    }

    @Test
    void expiredMemberDropsWholeGroupAndLeavesItIdle() {
        LiveConsumerGroup group = group("g1");
        LivePartition dead = assign("g1", 0, "dead-instance", now.minusSeconds(TIMEOUT + 1));
        LivePartition alive = assign("g1", 1, "live-instance", now.minusSeconds(5));
        consumerStateMap.put(key("g1"), ConsumerState.ACTIVE);

        reaper.reap(now);

        assertThat(activeSessions).doesNotContainKeys(dead.getSession(), alive.getSession());
        assertThat(group.getPartitions()).isEmpty();
        assertThat(consumerStateMap.get(key("g1"))).isEqualTo(ConsumerState.IDLE);
    }

    @Test
    void sessionExactlyAtDeadlineIsExpired() {
        LivePartition atDeadline = assign("g1", 0, "i1", now.minusSeconds(TIMEOUT));
        consumerStateMap.put(key("g1"), ConsumerState.ACTIVE);

        reaper.reap(now);

        assertThat(activeSessions).doesNotContainKey(atDeadline.getSession());
    }

    @Test
    void healthyGroupIsUntouched() {
        LiveConsumerGroup group = group("g1");
        LivePartition p0 = assign("g1", 0, "i1", now.minusSeconds(TIMEOUT - 1));
        LivePartition p1 = assign("g1", 1, "i2", now);
        consumerStateMap.put(key("g1"), ConsumerState.ACTIVE);

        reaper.reap(now);

        assertThat(activeSessions).containsKeys(p0.getSession(), p1.getSession());
        assertThat(group.getPartitions()).hasSize(2);
        assertThat(consumerStateMap.get(key("g1"))).isEqualTo(ConsumerState.ACTIVE);
    }

    @Test
    void groupMidRebalanceIsSkipped() {
        LiveConsumerGroup group = group("g1");
        LivePartition dead = assign("g1", 0, "i1", now.minusSeconds(TIMEOUT + 1));
        consumerStateMap.put(key("g1"), ConsumerState.REBALANCING);

        reaper.reap(now);

        assertThat(activeSessions).containsKey(dead.getSession());
        assertThat(group.getPartitions()).hasSize(1);
        assertThat(consumerStateMap.get(key("g1"))).isEqualTo(ConsumerState.REBALANCING);
    }

    @Test
    void otherGroupsAreNotAffected() {
        LivePartition dead = assign("g1", 0, "i1", now.minusSeconds(TIMEOUT + 1));
        LiveConsumerGroup other = group("g2");
        LivePartition healthy = assign("g2", 0, "i9", now);
        consumerStateMap.put(key("g1"), ConsumerState.ACTIVE);
        consumerStateMap.put(key("g2"), ConsumerState.ACTIVE);

        reaper.reap(now);

        assertThat(activeSessions).doesNotContainKey(dead.getSession());
        assertThat(activeSessions).containsKey(healthy.getSession());
        assertThat(other.getPartitions()).hasSize(1);
        assertThat(consumerStateMap.get(key("g2"))).isEqualTo(ConsumerState.ACTIVE);
    }

    @Test
    void orphanExpiredSessionIsRemoved() {
        LivePartition orphan = partition("g1", 0, "i1", now.minusSeconds(TIMEOUT + 1));
        activeSessions.put(orphan.getSession(), orphan);

        reaper.reap(now);

        assertThat(activeSessions).isEmpty();
        assertThat(consumerStateMap.get(key("g1"))).isEqualTo(ConsumerState.IDLE);
    }

    @Test
    void staleSessionOfRebalancedGroupIsRemovedWithoutResettingGroup() {
        // A join replaced the group's assignment, but an old expired session lingers in the index
        LiveConsumerGroup group = group("g1");
        LivePartition fresh = assign("g1", 0, "i1", now);
        LivePartition stale = partition("g1", 0, "i1", now.minusSeconds(TIMEOUT + 1));
        activeSessions.put(stale.getSession(), stale);
        consumerStateMap.put(key("g1"), ConsumerState.ACTIVE);

        reaper.reap(now);

        assertThat(activeSessions).doesNotContainKey(stale.getSession());
        assertThat(activeSessions).containsKey(fresh.getSession());
        assertThat(group.getPartitions()).containsValue(fresh);
        assertThat(consumerStateMap.get(key("g1"))).isEqualTo(ConsumerState.ACTIVE);
    }

    // --- helpers ---

    private static String key(String consumerGroup) {
        return groupKey(USER, TOPIC, consumerGroup);
    }

    private static LiveConsumerGroup group(String consumerGroup) {
        return activeListeners.computeIfAbsent(USER, u -> new LiveListener())
                .getTopics().computeIfAbsent(TOPIC, t -> new LiveTopic())
                .getConsumerGroups().computeIfAbsent(consumerGroup, g -> new LiveConsumerGroup());
    }

    /** Registers a partition in both the group tree and the session index, as a join does. */
    private static LivePartition assign(String consumerGroup, int partition, String instance, OffsetDateTime lastUpdated) {
        LivePartition lp = partition(consumerGroup, partition, instance, lastUpdated);
        group(consumerGroup).getPartitions().put(partition, lp);
        activeSessions.put(lp.getSession(), lp);
        return lp;
    }

    private static LivePartition partition(String consumerGroup, int partition, String instance, OffsetDateTime lastUpdated) {
        LivePartition lp = new LivePartition();
        lp.setUser(USER);
        lp.setTopic(TOPIC);
        lp.setConsumer(consumerGroup);
        lp.setPartition(partition);
        lp.setInstanceId(instance);
        lp.setSession(UUID.randomUUID().toString());
        lp.setOffset(0L);
        lp.setTimeout(TIMEOUT);
        lp.setLastUpdated(lastUpdated);
        return lp;
    }
}
