package com.streamlite.broker.consumer.service;

import com.streamlite.broker.consumer.dto.session.LiveConsumerGroup;
import com.streamlite.broker.consumer.dto.session.LivePartition;
import com.streamlite.broker.consumer.model.ConsumerMetadata;
import com.streamlite.broker.grpc.RpcConsumerMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.streamlite.broker.consumer.ConsumerConnections.*;
import static com.streamlite.broker.consumer.service.ConsumerStreamingServiceImpl.balancePartitions;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Drives {@link ConsumerStreamingServiceImpl#balancePartitions} directly with a fixed clock.
 * {@code activeSessions} is static, so each test starts and ends with it empty.
 */
class BalancePartitionsTest {

    private static final String USER = "tenant";
    private static final String TOPIC = "orders";
    private static final String GROUP = "billing";

    private final OffsetDateTime now = OffsetDateTime.parse("2026-12-14T12:00:00Z");

    @BeforeEach
    @AfterEach
    void clearRegistries() {
        activeSessions.clear();
        activeListeners.clear();
        consumerStateMap.clear();
    }

    @Test
    void firstJoinGetsEveryPartitionWithNewSessions() {
        LiveConsumerGroup group = new LiveConsumerGroup();

        Map<Integer, LivePartition> result = balancePartitions(join("a", 0), group, rows(3), now);

        assertThat(result).containsOnlyKeys(0, 1, 2);
        assertThat(result.values()).allSatisfy(lp -> {
            assertThat(lp.getInstanceId()).isEqualTo("a");
            assertThat(lp.getUser()).isEqualTo(USER);
            assertThat(lp.getTopic()).isEqualTo(TOPIC);
            assertThat(lp.getConsumer()).isEqualTo(GROUP);
            assertThat(lp.getOffset()).isEqualTo(100L + lp.getPartition());
            assertThat(lp.getLastUpdated()).isEqualTo(now);
            assertThat(activeSessions.get(lp.getSession())).isSameAs(lp);
        });
        assertThat(sessions(result)).hasSize(3);
    }

    @Test
    void secondJoinSpreadsRoundRobinAndReusesLiveSessions() {
        LiveConsumerGroup group = new LiveConsumerGroup();
        LivePartition s0 = existing(group, 0, "a", "s0", 300L, now.minusSeconds(10));
        LivePartition s1 = existing(group, 1, "a", "s1", 300L, now.minusSeconds(10));
        LivePartition s2 = existing(group, 2, "a", "s2", 300L, now.minusSeconds(10));

        Map<Integer, LivePartition> result = balancePartitions(join("b", 300), group, rows(3), now);

        // Instances sorted [a, b]: partition % 2 → 0:a, 1:b, 2:a
        assertThat(result.get(0).getInstanceId()).isEqualTo("a");
        assertThat(result.get(1).getInstanceId()).isEqualTo("b");
        assertThat(result.get(2).getInstanceId()).isEqualTo("a");

        Set<String> oldSessions = Set.of(s0.getSession(), s1.getSession(), s2.getSession());
        assertThat(oldSessions).contains(result.get(0).getSession(), result.get(2).getSession());
        assertThat(oldSessions).doesNotContain(result.get(1).getSession());

        // Exactly the new assignments are registered; the one session a no longer needs is gone
        assertThat(activeSessions.keySet()).containsExactlyInAnyOrderElementsOf(sessions(result));
    }

    @Test
    void instanceWithOnlyExpiredSessionsIsDropped() {
        LiveConsumerGroup group = new LiveConsumerGroup();
        existing(group, 0, "a", "live", 300L, now.minusSeconds(10));
        LivePartition dead = existing(group, 1, "dead", "expired", 300L, now.minusSeconds(301));

        Map<Integer, LivePartition> result = balancePartitions(join("a", 300), group, rows(2), now);

        assertThat(result.values()).extracting(LivePartition::getInstanceId).containsOnly("a");
        assertThat(sessions(result)).doesNotContain(dead.getSession());
        assertThat(activeSessions).doesNotContainKey(dead.getSession());
    }

    @Test
    void moreInstancesThanPartitionsLeavesSomeIdle() {
        LiveConsumerGroup group = new LiveConsumerGroup();
        existing(group, 0, "a", "sa", 300L, now.minusSeconds(10));
        existing(group, 1, "b", "sb", 300L, now.minusSeconds(10));

        Map<Integer, LivePartition> result = balancePartitions(join("c", 300), group, rows(2), now);

        // Sorted [a, b, c]: 0:a, 1:b, c gets nothing; a and b keep their sessions
        assertThat(result.get(0).getInstanceId()).isEqualTo("a");
        assertThat(result.get(0).getSession()).isEqualTo("sa");
        assertThat(result.get(1).getInstanceId()).isEqualTo("b");
        assertThat(result.get(1).getSession()).isEqualTo("sb");
    }

    @Test
    void timeoutsKeepTheLargestKnownWithAFloor() {
        LiveConsumerGroup group = new LiveConsumerGroup();
        existing(group, 0, "a", "sa0", 600L, now.minusSeconds(10));
        existing(group, 1, "a", "sa1", 400L, now.minusSeconds(10));

        Map<Integer, LivePartition> withLongTimeout = balancePartitions(join("b", 900), group, rows(2), now);
        assertThat(withLongTimeout.get(0).getTimeout()).isEqualTo(600L);   // a: largest of its old timeouts
        assertThat(withLongTimeout.get(1).getTimeout()).isEqualTo(900L);   // b: the timeout it sent

        activeSessions.clear();
        LiveConsumerGroup fresh = new LiveConsumerGroup();
        Map<Integer, LivePartition> withShortTimeout = balancePartitions(join("b", 10), fresh, rows(1), now);
        assertThat(withShortTimeout.get(0).getTimeout()).isEqualTo(LivePartition.DEFAULT_TIMEOUT_SECONDS);
    }

    @Test
    void eachInstanceKeepsTheBatchSizeItJoinedWith() {
        LiveConsumerGroup group = new LiveConsumerGroup();
        existing(group, 0, "a", "sa0", 300L, now.minusSeconds(10)).setBatchSize(50);
        existing(group, 1, "a", "sa1", 300L, now.minusSeconds(10)).setBatchSize(50);

        RpcConsumerMetadata bJoins = join("b", 300).toBuilder().setBatchSize(100).build();
        Map<Integer, LivePartition> result = balancePartitions(bJoins, group, rows(2), now);
        assertThat(result.get(0).getBatchSize()).isEqualTo(50);    // a: unchanged by b's join
        assertThat(result.get(1).getBatchSize()).isEqualTo(100);   // b: the size it sent

        activeSessions.clear();
        Map<Integer, LivePartition> unset = balancePartitions(join("c", 300), new LiveConsumerGroup(), rows(1), now);
        assertThat(unset.get(0).getBatchSize()).isEqualTo(LivePartition.DEFAULT_BATCH_SIZE);
    }

    private static RpcConsumerMetadata join(String instanceId, long timeout) {
        return RpcConsumerMetadata.newBuilder()
                .setUser(USER).setTopic(TOPIC).setConsumerGroup(GROUP)
                .setInstanceId(instanceId).setTimeout(timeout)
                .build();
    }

    /** Committed-offset rows for partitions 0..count-1, with offset 100 + partition. */
    private static List<ConsumerMetadata> rows(int count) {
        return IntStream.range(0, count)
                .mapToObj(p -> ConsumerMetadata.builder()
                        .name(GROUP).partitionId(p).partitionOffset(100L + p)
                        .build())
                .toList();
    }

    /** Puts an existing assignment into the group and registers its session, as a previous rebalance would. */
    private static LivePartition existing(LiveConsumerGroup group, int partition, String instance, String session,
                                          long timeout, OffsetDateTime lastUpdated) {
        LivePartition lp = new LivePartition();
        lp.setUser(USER);
        lp.setTopic(TOPIC);
        lp.setConsumer(GROUP);
        lp.setPartition(partition);
        lp.setInstanceId(instance);
        lp.setSession(session);
        lp.setOffset(0L);
        lp.setTimeout(timeout);
        lp.setLastUpdated(lastUpdated);
        group.getPartitions().put(partition, lp);
        activeSessions.put(session, lp);
        return lp;
    }

    private static Set<String> sessions(Map<Integer, LivePartition> result) {
        return result.values().stream().map(LivePartition::getSession).collect(Collectors.toSet());
    }
}
