package com.streamlite.broker.consumer;

import com.streamlite.broker.consumer.dto.ConsumerState;
import com.streamlite.broker.consumer.dto.session.LiveConsumerGroup;
import com.streamlite.broker.consumer.dto.session.LivePartition;
import com.streamlite.broker.consumer.dto.session.LiveListener;

import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Process-wide, in-memory registry of live consumer sessions and consumer group state.
 *
 * This state is not persisted or shared across broker instances: a broker restart drops every
 * session, and clients must {@code join} again. Committed offsets live in {@code consumer_metadata}
 * and survive restarts; everything here only tracks who is currently reading which partition.
 */
public class ConsumerConnections {

    // Store session → assigned partition info
    /** Session id (random UUID issued on join) to the partition it is assigned. A session is live only while present here. */
    public static ConcurrentHashMap<String, LivePartition> activeSessions = new ConcurrentHashMap<>();
    // Store userId → live user
    /** Tenant id to its live assignment tree (topic, then consumer group, then partition). Inner maps are plain {@link java.util.HashMap}s. */
    public static ConcurrentHashMap<String, LiveListener> activeListeners = new ConcurrentHashMap<>();
    // Store user;topic;consumer → consumer → state
    /** Key {@code user;topic;consumerGroup} to the group's {@link ConsumerState}; used as a coarse guard against concurrent rebalances. */
    public static ConcurrentHashMap<String, ConsumerState> consumerStateMap = new ConcurrentHashMap<>();

    /**
     * Looks up a session that is still within its heartbeat timeout. An expired session is removed
     * from {@link #activeSessions} on the spot and reported as absent, so it stops working the moment
     * its deadline passes instead of at the next rebalance or reaper sweep.
     *
     * @return the session's assignment, or {@code null} if it is unknown or expired
     */
    public static LivePartition liveSession(String session) {
        if (session == null) return null;
        LivePartition livePartition = activeSessions.get(session);
        if (livePartition == null) return null;
        if (livePartition.isExpired(OffsetDateTime.now())) {
            activeSessions.remove(session, livePartition);
            return null;
        }
        return livePartition;
    }

    /**
     * Drops every session of a consumer group and clears its assignment tree. Surviving instances see
     * {@code connected=false} on their next pulse or ack, find the group IDLE on {@code refresh}, and
     * {@code join} again, which rebalances the partitions across whoever is still alive.
     * Callers must hold the group in {@link ConsumerState#REBALANCING}.
     */
    public static void dropGroupSessions(LiveConsumerGroup liveConsumerGroup) {
        liveConsumerGroup.getPartitions().values()
                .forEach(livePartition -> activeSessions.remove(livePartition.getSession()));
        liveConsumerGroup.setPartitions(new HashMap<>());
    }

    /** Key of {@link #consumerStateMap} for a group. */
    public static String groupKey(String user, String topic, String consumerGroup) {
        return user + ";" + topic + ";" + consumerGroup;
    }

}
