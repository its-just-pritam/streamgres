package com.streamlite.broker.platform.dto;

import com.streamlite.broker.topic.model.CleanupPolicy;
import com.streamlite.broker.topic.model.TopicType;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.OffsetDateTime;
import java.util.List;

/**
 * Read models returned by the platform (UI) API.
 */
public final class PlatformDtos {

    private PlatformDtos() {}

    /**
     * Offset range and size of one partition table.
     *
     * @param earliestOffset  lowest stored offset, {@code null} if the partition is empty
     * @param latestOffset    highest stored offset, {@code null} if the partition is empty
     * @param messages        {@code latest - earliest + 1}; an upper bound, since offsets can have gaps
     * @param latestTimestamp newest message timestamp, {@code null} if empty
     * @param sizeBytes       TimescaleDB hypertable size; only computed for topic detail, otherwise {@code null}
     * @param available       {@code false} if the partition table could not be queried (other fields are then empty)
     */
    public record PartitionStats(
            int partition,
            Long earliestOffset,
            Long latestOffset,
            @Schema(description = "latest - earliest + 1; an upper bound, since offsets can have gaps")
            long messages,
            OffsetDateTime latestTimestamp,
            @Schema(description = "On-disk size; only set by the topic statistics endpoint", nullable = true)
            Long sizeBytes,
            boolean available) {}

    /**
     * A topic's configuration plus aggregate activity across its partitions.
     *
     * @param type           partition table type (for example classic, priority or distinct)
     * @param messages       sum of {@link PartitionStats#messages()} over all partitions
     * @param consumerGroups number of consumer groups with committed-offset rows on this topic
     * @param totalLag       sum of every group's {@link GroupStatus#totalLag()}
     * @param liveMembers    sum of every group's live member count
     */
    public record TopicSummary(
            String name,
            TopicType type,
            int partitions,
            Integer retentionHours,
            CleanupPolicy cleanupPolicy,
            String environment,
            String description,
            List<String> tags,
            OffsetDateTime createdAt,
            long messages,
            OffsetDateTime latestTimestamp,
            int consumerGroups,
            long totalLag,
            int liveMembers) {}

    /**
     * Topic detail: the summary plus per-partition statistics including on-disk size.
     *
     * @param totalSizeBytes sum of the partition sizes that could be read
     */
    public record TopicStats(
            TopicSummary topic,
            long totalSizeBytes,
            List<PartitionStats> partitions) {}

    /**
     * Dashboard totals for one tenant, summed over its topics.
     *
     * @param user         the tenant id
     * @param liveSessions number of broker sessions for this tenant that are currently live
     */
    public record Overview(
            String user,
            int topics,
            int partitions,
            long messages,
            int consumerGroups,
            int liveSessions,
            long totalLag,
            List<TopicSummary> topicSummaries) {}

    /**
     * One partition of a consumer group: the committed offset from the database, joined with the
     * broker's in-memory session that currently owns the partition (if any).
     *
     * @param committedOffset last acknowledged offset; 0 when nothing has been committed
     * @param latestOffset    highest offset in the partition, {@code null} if empty or unreadable
     * @param lag             {@code latestOffset - committedOffset}, never negative
     * @param committedAt     when the offset row was last updated
     * @param instanceId      consumer instance holding the partition, {@code null} if unassigned
     * @param session         broker session id of that assignment
     * @param lastHeartbeat   last heartbeat or ack seen on that session
     * @param live            whether the session still exists and its heartbeat is within its timeout
     */
    public record GroupPartition(
            int partition,
            long committedOffset,
            Long latestOffset,
            @Schema(description = "latestOffset - committedOffset, never negative")
            long lag,
            OffsetDateTime committedAt,
            String instanceId,
            String session,
            OffsetDateTime lastHeartbeat,
            boolean live) {}

    /**
     * Status of one consumer group on one topic.
     *
     * @param state   {@code REBALANCING} while the broker is reassigning partitions, otherwise
     *                {@code ACTIVE} if it has live members, else {@code EMPTY}
     * @param members number of distinct consumer instances holding at least one live partition
     */
    public record GroupStatus(
            String name,
            String topic,
            @Schema(allowableValues = {"ACTIVE", "EMPTY", "REBALANCING"})
            String state,
            int members,
            long totalLag,
            List<GroupPartition> partitions) {}

    /**
     * A partition assignment held in the broker's memory, live or stale.
     *
     * @param offset         the session's committed position: loaded at assignment, raised by acks (0 if unknown)
     * @param timeoutSeconds heartbeat timeout of the session; 300 when the consumer set none
     * @param live           whether the session still exists and its heartbeat is within the timeout
     */
    public record LiveSession(
            String topic,
            String consumerGroup,
            int partition,
            String instanceId,
            String session,
            long offset,
            OffsetDateTime lastHeartbeat,
            long timeoutSeconds,
            boolean live) {}

    /**
     * A stored message as read by the UI's message browser.
     *
     * @param timestamp event timestamp (the hypertable's time column)
     * @param key       key decoded as UTF-8, may be {@code null}
     * @param value     value decoded as UTF-8
     * @param headers   headers as JSON text
     * @param createdAt when the row was inserted
     */
    public record BrowsedMessage(
            int partition,
            long offset,
            OffsetDateTime timestamp,
            String key,
            String value,
            String headers,
            OffsetDateTime createdAt) {}

    /**
     * Result of a browse call.
     *
     * @param partition the partition browsed, or {@code null} when messages were merged across partitions
     */
    public record MessagePage(
            Integer partition,
            List<BrowsedMessage> messages) {}

    /**
     * Request to move a consumer group's committed offsets.
     *
     * @param partition partition to reset, or {@code null} for every partition of the group
     * @param position  {@code earliest} (default; replay all retained messages), {@code latest}
     *                  (skip to the end) or {@code offset}; case-insensitive
     * @param offset    the committed offset to set; required and non-negative when position is {@code offset}
     */
    @Schema(description = "Where to move a consumer group's committed offsets")
    public record OffsetResetRequest(
            @Schema(description = "Partition to reset; omit for every partition", nullable = true)
            Integer partition,
            @Schema(description = "Target position (case-insensitive)", allowableValues = {"earliest", "latest", "offset"}, defaultValue = "earliest")
            String position,
            @Schema(description = "Offset to commit; required and non-negative when `position` is `offset`", nullable = true, minimum = "0")
            Long offset) {}

    /**
     * Manual acknowledgement from a browser live consumer running with auto-ack off.
     *
     * @param session broker session id of the partition assignment (from the {@code assignment} SSE event)
     * @param offset  highest offset processed; the broker never moves a session's offset backwards
     */
    @Schema(description = "Manual acknowledgement from a live consumer opened with `autoAck=false`")
    public record LiveAckRequest(
            @Schema(description = "Session id of the partition assignment, from the `assignment` event")
            String session,
            int partition,
            @Schema(description = "Highest offset processed; offsets never move backwards")
            long offset) {}

    /** The partition the broker would route a message with this key to. */
    public record PartitionForKey(
            String key,
            int partition) {}

    /**
     * The console's Performance page for one tenant over a time range, read from Prometheus. Series are
     * [epoch seconds, value] pairs; latencies are in milliseconds. {@code broker} is only set for the ADMIN tenant.
     *
     * @param available false when Prometheus is not configured or did not answer; {@code message} says which
     * @param topic     the topic the series are narrowed to, or null for all of the tenant's topics
     * @param producedTotal    messages produced over the range
     * @param producedPrevious messages produced over the range before it, for comparison
     */
    public record Performance(
            String range,
            long stepSeconds,
            boolean available,
            String message,
            String topic,
            List<double[]> produced,
            List<double[]> delivered,
            List<double[]> lag,
            List<double[]> ingestP50,
            List<double[]> ingestP95,
            List<double[]> ingestP99,
            List<double[]> readP50,
            List<double[]> readP95,
            List<double[]> readP99,
            double producedTotal,
            double producedPrevious,
            List<RefusalStat> errors,
            BrokerHealth broker) {

        public static Performance unavailable(String range, long stepSeconds, String topic, String message) {
            return new Performance(range, stepSeconds, false, message, topic, List.of(), List.of(), List.of(),
                    List.of(), List.of(), List.of(), List.of(), List.of(), List.of(), 0, 0, List.of(), null);
        }
    }

    /** One kind of failed or refused call: its total over the range and its count per step. */
    public record RefusalStat(String key, String label, double total, List<double[]> points) {
    }

    /** Whole-broker health, shared by every tenant. CPU in percent of the process, heap in bytes. */
    public record BrokerHealth(
            List<double[]> cpu,
            double cores,
            List<double[]> heapUsed,
            double heapMax,
            List<double[]> dbActive,
            double dbMax,
            double dbPending,
            double acquireMs,
            List<double[]> grpcOpen) {
    }
}
