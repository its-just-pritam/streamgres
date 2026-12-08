package com.streamlite.broker.consumer;

import com.streamlite.broker.consumer.dto.ConsumerState;
import com.streamlite.broker.consumer.dto.session.LivePartition;
import com.streamlite.broker.consumer.dto.session.LiveUser;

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
    public static ConcurrentHashMap<String, LiveUser> activeUsers = new ConcurrentHashMap<>();
    // Store user;topic;consumer → consumer → state
    /** Key {@code user;topic;consumerGroup} to the group's {@link ConsumerState}; used as a coarse guard against concurrent rebalances. */
    public static ConcurrentHashMap<String, ConsumerState> consumerStateMap = new ConcurrentHashMap<>();

}
