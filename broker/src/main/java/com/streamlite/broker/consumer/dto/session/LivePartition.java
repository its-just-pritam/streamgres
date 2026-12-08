package com.streamlite.broker.consumer.dto.session;

import lombok.Getter;
import lombok.Setter;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * One partition's assignment to a consumer instance, identified by a session id.
 *
 * Created during rebalancing in {@link com.streamlite.broker.consumer.service.ConsumerStreamingServiceImpl}
 * and kept in both the per-group tree and the session index.
 */
@Getter
@Setter
public class LivePartition {

    /** Tenant id. */
    private String user;
    private String topic;
    /** Consumer group name. */
    private String consumer;
    private Integer partition;
    /** Random UUID the client sends on {@code listen}, {@code ack} and {@code pulse} to address this partition. */
    private String session;
    /** Client-chosen id of the consumer instance that owns this partition. */
    private String instanceId;
    /** Highest offset acknowledged through this session (seeded from the committed offset). */
    private Long offset;
    /** Heartbeat timeout in seconds (at least 300); past {@code lastUpdated + timeout} the session is dropped on the next rebalance. */
    private Long timeout;
    /** Time of the last pulse or matching ack, or of assignment. */
    private OffsetDateTime lastUpdated;

}
