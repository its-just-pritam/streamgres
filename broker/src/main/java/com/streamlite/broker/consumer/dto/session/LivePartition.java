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
    /** Heartbeat timeout in seconds (at least 300); past {@code lastUpdated + timeout} the session is expired (see {@link #isExpired}). */
    private Long timeout;
    /** Most messages one {@code listen} heartbeat returns for this session, as the owning instance set on join (1 to {@link #MAX_BATCH_SIZE}). */
    private Integer batchSize;
    /** Time of the last pulse or matching ack, or of assignment. */
    private OffsetDateTime lastUpdated;

    /** Timeout applied when none is set. */
    public static final long DEFAULT_TIMEOUT_SECONDS = 300L;
    /** Batch size applied when the instance set none (sent 0). */
    public static final int DEFAULT_BATCH_SIZE = 10;
    /** Largest batch size an instance may ask for on join. */
    public static final int MAX_BATCH_SIZE = 100;

    /** This session's batch size, or the default when none is set. */
    public int batchSizeOrDefault() {
        return batchSize != null && batchSize > 0 ? batchSize : DEFAULT_BATCH_SIZE;
    }

    /**
     * Whether this session's heartbeat deadline ({@code lastUpdated + timeout}) has passed at {@code now}.
     * The single definition of session liveness: an expired session is refused on use and reaped by
     * {@link com.streamlite.broker.consumer.service.SessionReaper}; it can not be revived by a late pulse.
     */
    public boolean isExpired(OffsetDateTime now) {
        if (lastUpdated == null) return true;
        long t = timeout != null ? timeout : DEFAULT_TIMEOUT_SECONDS;
        return !now.isBefore(lastUpdated.plusSeconds(t));
    }

}
