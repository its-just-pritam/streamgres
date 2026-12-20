package com.streamlite.broker.consumer.dto;

/**
 * Lifecycle state of a consumer group on a topic, tracked per broker in
 * {@link com.streamlite.broker.consumer.ConsumerConnections#consumerStateMap}.
 *
 * The name is also sent to gRPC clients as {@code consumerStatus} in partition assignments.
 */
public enum ConsumerState {
    /** Assignments are settled and can be served by {@code refresh}. */
    ACTIVE,
    /** No rebalance in progress and no settled assignment yet (or the group was just cleared by {@code leave}). */
    IDLE,
    /** A {@code join} or {@code leave} is rewriting assignments; other joins and refreshes are turned away. */
    REBALANCING,
    /** Reserved; not currently set anywhere in the broker. */
    ERROR
}
