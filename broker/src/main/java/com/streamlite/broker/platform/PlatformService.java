package com.streamlite.broker.platform;

import com.streamlite.broker.consumer.dto.ConsumerState;
import com.streamlite.broker.consumer.dto.session.LiveConsumerGroup;
import com.streamlite.broker.consumer.dto.session.LivePartition;
import com.streamlite.broker.consumer.dto.session.LiveTopic;
import com.streamlite.broker.consumer.dto.session.LiveUser;
import com.streamlite.broker.consumer.exception.ConsumerConflictException;
import com.streamlite.broker.consumer.exception.ConsumerNotFoundException;
import com.streamlite.broker.consumer.model.ConsumerMetadata;
import com.streamlite.broker.consumer.repository.ConsumerMetadataRepository;
import com.streamlite.broker.partition.PartitionHashGenerator;
import com.streamlite.broker.platform.dto.PlatformDtos.*;
import com.streamlite.broker.topic.exception.TopicInvalidException;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.topic.repository.TopicMetadataRepository;
import com.streamlite.broker.user.exception.UserNotFoundException;
import com.streamlite.broker.user.model.TopicUser;
import com.streamlite.broker.user.repository.TopicUserRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.streamlite.broker.consumer.ConsumerConnections.*;

/**
 * Read-mostly queries behind the web UI: partition statistics, message browsing,
 * consumer lag and the broker's in-memory session state.
 *
 * Offsets and message counts come from SQL on the per-partition tables
 * ({@code <topic>_partition_<n>}); committed offsets from {@code consumer_metadata}; liveness
 * from the static maps in {@link com.streamlite.broker.consumer.ConsumerConnections}, which
 * only reflect consumers connected to this broker instance. Results are computed on every
 * call, with no caching.
 */
@Slf4j
@Service
public class PlatformService {

    private static final Pattern SAFE_NAME = Pattern.compile("[a-zA-Z0-9_]+");
    private static final int MAX_BROWSE_LIMIT = 500;

    private final JdbcTemplate datastoreTemplate;
    private final TopicUserRepository topicUserRepository;
    private final TopicMetadataRepository topicMetadataRepository;
    private final ConsumerMetadataRepository consumerMetadataRepository;

    public PlatformService(
            @Qualifier("datastoreTemplate") JdbcTemplate datastoreTemplate,
            TopicUserRepository topicUserRepository,
            TopicMetadataRepository topicMetadataRepository,
            ConsumerMetadataRepository consumerMetadataRepository) {
        this.datastoreTemplate = datastoreTemplate;
        this.topicUserRepository = topicUserRepository;
        this.topicMetadataRepository = topicMetadataRepository;
        this.consumerMetadataRepository = consumerMetadataRepository;
    }

    // ---------------------------------------------------------------- lookups

    /** All registered tenant ids, sorted. */
    public List<String> tenants() {
        return topicUserRepository.findAll().stream()
                .map(TopicUser::getTenantId)
                .sorted()
                .toList();
    }

    /** @throws UserNotFoundException if no user has this tenant id */
    TopicUser user(String tenantId) {
        return topicUserRepository.findByTenantId(tenantId)
                .orElseThrow(() -> new UserNotFoundException("User " + tenantId + " not found!"));
    }

    /** @throws TopicNotFoundException if the user owns no topic with this name */
    TopicMetadata topic(TopicUser user, String topicName) {
        return topicMetadataRepository.findByUserIdAndTopicName(user.getId(), topicName)
                .orElseThrow(() -> new TopicNotFoundException("Topic " + topicName + " does not exist!"));
    }

    /**
     * Name of a partition's table. The topic name is concatenated into SQL, so it must be
     * alphanumeric/underscore only.
     *
     * @throws TopicInvalidException if the name contains any other character
     */
    private static String partitionTable(String topicName, int partition) {
        if (!SAFE_NAME.matcher(topicName).matches())
            throw new TopicInvalidException("Invalid topic name: " + topicName);
        return topicName + "_partition_" + partition;
    }

    // ---------------------------------------------------------------- statistics

    /**
     * Offset range, approximate count and latest timestamp of one partition, plus its
     * hypertable size when {@code withSize} is set. Never throws for a missing or unreadable
     * table: the failure is logged and a stats row with {@code available = false} is returned.
     * An invalid topic name is also reported this way.
     */
    PartitionStats partitionStats(String topicName, int partition, boolean withSize) {
        String table = partitionTable(topicName, partition);
        try {
            Map<String, Object> row = datastoreTemplate.queryForMap(
                    "SELECT min(msg_offset) AS earliest, max(msg_offset) AS latest, max(timestamp) AS latest_ts FROM " + table);
            Long earliest = row.get("earliest") == null ? null : ((Number) row.get("earliest")).longValue();
            Long latest = row.get("latest") == null ? null : ((Number) row.get("latest")).longValue();
            OffsetDateTime latestTs = toOffsetDateTime(row.get("latest_ts"));

            // Offsets are a BIGSERIAL, so the range is the message count (gaps only appear after failed inserts)
            long messages = latest == null ? 0 : latest - earliest + 1;

            Long size = null;
            if (withSize)
                size = datastoreTemplate.queryForObject("SELECT hypertable_size(?::regclass)", Long.class, table);

            return new PartitionStats(partition, earliest, latest, messages, latestTs, size, true);
        } catch (Exception e) {
            log.warn("Could not read stats for {}: {}", table, e.getMessage());
            return new PartitionStats(partition, null, null, 0, null, null, false);
        }
    }

    private List<PartitionStats> allPartitionStats(TopicMetadata topic, boolean withSize) {
        List<PartitionStats> stats = new ArrayList<>();
        for (int p = 0; p < topic.getPartitions(); p++)
            stats.add(partitionStats(topic.getTopicName(), p, withSize));
        return stats;
    }

    /** Combines a topic's metadata, the given partition stats and its consumer groups' lag and members. */
    private TopicSummary summarize(String tenantId, TopicUser user, TopicMetadata topic, List<PartitionStats> stats) {
        long messages = stats.stream().mapToLong(PartitionStats::messages).sum();
        OffsetDateTime latestTs = stats.stream()
                .map(PartitionStats::latestTimestamp)
                .filter(Objects::nonNull)
                .max(Comparator.naturalOrder())
                .orElse(null);

        List<GroupStatus> groups = groups(tenantId, user, topic, stats);
        long lag = groups.stream().mapToLong(GroupStatus::totalLag).sum();
        int live = groups.stream().mapToInt(GroupStatus::members).sum();

        return new TopicSummary(
                topic.getTopicName(),
                topic.getType(),
                topic.getPartitions(),
                topic.getRetentionHours(),
                topic.getCleanupPolicy(),
                topic.getEnvironment(),
                topic.getDescription(),
                topic.getTags() == null ? List.of() : Arrays.asList(topic.getTags()),
                topic.getCreatedAt(),
                messages,
                latestTs,
                groups.size(),
                lag,
                live);
    }

    /**
     * Summaries of all the tenant's topics (sorted by name, without partition sizes) and their totals.
     *
     * @throws UserNotFoundException if the tenant does not exist
     */
    public Overview overview(String tenantId) {
        TopicUser user = user(tenantId);
        List<TopicSummary> summaries = topicMetadataRepository.findByUserId(user.getId()).stream()
                .sorted(Comparator.comparing(TopicMetadata::getTopicName))
                .map(topic -> summarize(tenantId, user, topic, allPartitionStats(topic, false)))
                .toList();

        long liveSessions = sessions(tenantId).stream().filter(LiveSession::live).count();

        return new Overview(
                tenantId,
                summaries.size(),
                summaries.stream().mapToInt(TopicSummary::partitions).sum(),
                summaries.stream().mapToLong(TopicSummary::messages).sum(),
                summaries.stream().mapToInt(TopicSummary::consumerGroups).sum(),
                (int) liveSessions,
                summaries.stream().mapToLong(TopicSummary::totalLag).sum(),
                summaries);
    }

    /**
     * Topic summary plus per-partition stats including hypertable sizes.
     *
     * @throws UserNotFoundException  if the tenant does not exist
     * @throws TopicNotFoundException if the topic does not exist
     */
    public TopicStats topicStats(String tenantId, String topicName) {
        TopicUser user = user(tenantId);
        TopicMetadata topic = topic(user, topicName);
        List<PartitionStats> stats = allPartitionStats(topic, true);
        long size = stats.stream().map(PartitionStats::sizeBytes).filter(Objects::nonNull).mapToLong(Long::longValue).sum();
        return new TopicStats(summarize(tenantId, user, topic, stats), size, stats);
    }

    /**
     * Partition a message with this key is routed to, via {@link PartitionHashGenerator}.
     * A {@code null} key would give a random partition, as at ingestion.
     */
    public PartitionForKey partitionForKey(String tenantId, String topicName, String key) {
        TopicMetadata topic = topic(user(tenantId), topicName);
        return new PartitionForKey(key, PartitionHashGenerator.getPartition(key, topic.getPartitions()));
    }

    // ---------------------------------------------------------------- message browsing

    /**
     * Reads messages without touching any consumer offset.
     * With {@code from} set, returns messages at or after that offset (oldest first);
     * otherwise returns the newest {@code limit} messages.
     * Without a partition, the newest messages across all partitions are merged by timestamp.
     * In that case {@code from} is ignored and the result is newest first; a single partition
     * is returned in ascending offset order. {@code limit} is clamped to 1..500.
     *
     * @throws TopicInvalidException if {@code partition} is outside the topic's range
     */
    public MessagePage browse(String tenantId, String topicName, Integer partition, Long from, int limit) {
        TopicMetadata topic = topic(user(tenantId), topicName);
        int capped = Math.max(1, Math.min(limit, MAX_BROWSE_LIMIT));

        if (partition != null) {
            if (partition < 0 || partition >= topic.getPartitions())
                throw new TopicInvalidException("Partition " + partition + " does not exist on topic " + topicName);
            return new MessagePage(partition, readPartition(topicName, partition, from, capped));
        }

        List<BrowsedMessage> merged = new ArrayList<>();
        for (int p = 0; p < topic.getPartitions(); p++)
            merged.addAll(readPartition(topicName, p, null, capped));

        merged.sort(Comparator.comparing(BrowsedMessage::timestamp).reversed()
                .thenComparing(Comparator.comparingLong(BrowsedMessage::offset).reversed()));
        return new MessagePage(null, merged.stream().limit(capped).toList());
    }

    /**
     * Up to {@code limit} messages of one partition in ascending offset order: from offset
     * {@code from} onwards, or the newest ones if {@code from} is {@code null}. Returns an empty
     * list (and logs) if the table cannot be read.
     */
    private List<BrowsedMessage> readPartition(String topicName, int partition, Long from, int limit) {
        String table = partitionTable(topicName, partition);
        String columns = "msg_offset, timestamp, msg_key, msg_value, msg_headers::text AS headers, created_at";
        try {
            if (from != null) {
                return datastoreTemplate.query(
                        "SELECT " + columns + " FROM " + table + " WHERE msg_offset >= ? ORDER BY msg_offset ASC LIMIT ?",
                        (rs, i) -> mapMessage(rs, partition), from, limit);
            }
            List<BrowsedMessage> newest = new ArrayList<>(datastoreTemplate.query(
                    "SELECT " + columns + " FROM " + table + " ORDER BY msg_offset DESC LIMIT ?",
                    (rs, i) -> mapMessage(rs, partition), limit));
            Collections.reverse(newest);
            return newest;
        } catch (Exception e) {
            log.warn("Could not browse {}: {}", table, e.getMessage());
            return List.of();
        }
    }

    private static BrowsedMessage mapMessage(ResultSet rs, int partition) throws SQLException {
        return new BrowsedMessage(
                partition,
                rs.getLong("msg_offset"),
                toOffsetDateTime(rs.getTimestamp("timestamp")),
                readText(rs, "msg_key"),
                readText(rs, "msg_value"),
                rs.getString("headers"),
                toOffsetDateTime(rs.getTimestamp("created_at")));
    }

    /** Reads a binary/text column as UTF-8, or {@code null} for SQL NULL. */
    private static String readText(ResultSet rs, String column) throws SQLException {
        try (InputStream stream = rs.getBinaryStream(column)) {
            return stream == null ? null : new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new SQLException(e);
        }
    }

    /** Converts a JDBC timestamp value to UTC; {@code null} for anything else, including null. */
    private static OffsetDateTime toOffsetDateTime(Object value) {
        if (value instanceof Timestamp ts)
            return ts.toInstant().atOffset(ZoneOffset.UTC);
        if (value instanceof OffsetDateTime odt)
            return odt;
        return null;
    }

    // ---------------------------------------------------------------- consumer groups

    /**
     * Every consumer group on the topic, sorted by name.
     *
     * @throws UserNotFoundException  if the tenant does not exist
     * @throws TopicNotFoundException if the topic does not exist
     */
    public List<GroupStatus> groups(String tenantId, String topicName) {
        TopicUser user = user(tenantId);
        TopicMetadata topic = topic(user, topicName);
        return groups(tenantId, user, topic, allPartitionStats(topic, false));
    }

    /**
     * One consumer group on the topic.
     *
     * @throws ConsumerNotFoundException if the topic has no group with this name
     */
    public GroupStatus group(String tenantId, String topicName, String groupName) {
        return groups(tenantId, topicName).stream()
                .filter(g -> g.name().equals(groupName))
                .findFirst()
                .orElseThrow(() -> new ConsumerNotFoundException("Consumer " + groupName + " does not exist!"));
    }

    /**
     * Builds group statuses from the committed-offset rows, grouped by consumer name. Lag per
     * partition is {@code latest - committed} (0 when the partition is empty or unreadable).
     * The state is REBALANCING if the broker says so, else ACTIVE with at least one live member,
     * else EMPTY.
     */
    private List<GroupStatus> groups(String tenantId, TopicUser user, TopicMetadata topic, List<PartitionStats> stats) {
        Map<Integer, PartitionStats> statsByPartition = stats.stream()
                .collect(Collectors.toMap(PartitionStats::partition, s -> s));

        Map<String, List<ConsumerMetadata>> byGroup = consumerMetadataRepository
                .findByUserIdAndTopicId(user.getId(), topic.getId()).stream()
                .collect(Collectors.groupingBy(ConsumerMetadata::getName, TreeMap::new, Collectors.toList()));

        List<GroupStatus> result = new ArrayList<>();
        for (Map.Entry<String, List<ConsumerMetadata>> entry : byGroup.entrySet()) {
            String groupName = entry.getKey();
            Map<Integer, LivePartition> live = livePartitions(tenantId, topic.getTopicName(), groupName);
            OffsetDateTime now = OffsetDateTime.now();

            List<GroupPartition> partitions = entry.getValue().stream()
                    .sorted(Comparator.comparing(ConsumerMetadata::getPartitionId))
                    .map(cm -> {
                        PartitionStats ps = statsByPartition.get(cm.getPartitionId());
                        Long latest = ps == null ? null : ps.latestOffset();
                        long committed = Optional.ofNullable(cm.getPartitionOffset()).orElse(0L);
                        long lag = latest == null ? 0 : Math.max(0, latest - committed);

                        LivePartition lp = live.get(cm.getPartitionId());
                        boolean isLive = lp != null && isLive(lp, now);
                        return new GroupPartition(
                                cm.getPartitionId(),
                                committed,
                                latest,
                                lag,
                                cm.getUpdatedAt(),
                                lp == null ? null : lp.getInstanceId(),
                                lp == null ? null : lp.getSession(),
                                lp == null ? null : lp.getLastUpdated(),
                                isLive);
                    })
                    .toList();

            int members = (int) partitions.stream()
                    .filter(GroupPartition::live)
                    .map(GroupPartition::instanceId)
                    .distinct()
                    .count();

            ConsumerState state = consumerStateMap.getOrDefault(
                    tenantId + ";" + topic.getTopicName() + ";" + groupName, ConsumerState.IDLE);
            String displayState = state == ConsumerState.REBALANCING ? "REBALANCING"
                    : members > 0 ? "ACTIVE" : "EMPTY";

            result.add(new GroupStatus(
                    groupName,
                    topic.getTopicName(),
                    displayState,
                    members,
                    partitions.stream().mapToLong(GroupPartition::lag).sum(),
                    partitions));
        }
        return result;
    }

    /**
     * A partition assignment is live if its session is still registered with the broker and its
     * last heartbeat or ack is within the session timeout (300 s when unset).
     */
    private static boolean isLive(LivePartition lp, OffsetDateTime now) {
        return lp.getSession() != null
                && activeSessions.containsKey(lp.getSession())
                && lp.getLastUpdated() != null
                && now.isBefore(lp.getLastUpdated().plusSeconds(Optional.ofNullable(lp.getTimeout()).orElse(300L)));
    }

    /** Snapshot of the broker's in-memory assignments for a group, keyed by partition; empty if none. */
    private static Map<Integer, LivePartition> livePartitions(String tenantId, String topicName, String groupName) {
        LiveUser liveUser = activeUsers.get(tenantId);
        if (liveUser == null) return Map.of();
        LiveTopic liveTopic = liveUser.getTopics().get(topicName);
        if (liveTopic == null) return Map.of();
        LiveConsumerGroup group = liveTopic.getConsumerGroups().get(groupName);
        if (group == null) return Map.of();
        // The broker mutates these maps from gRPC threads; work on a copy
        return new HashMap<>(group.getPartitions());
    }

    /**
     * Moves a consumer group's committed offsets. Refused while the group has live members,
     * since they would immediately overwrite the new position with their next ack.
     *
     * The committed offset is the last consumed one, so delivery resumes after it.
     * {@code earliest} sets it to one below the oldest retained offset (0 if the partition is
     * empty), {@code latest} to the newest offset (unchanged if empty) and {@code offset} to the
     * requested value; results are clamped to at least 0. Each row's leader broker is cleared.
     * All target partitions are validated before anything is saved.
     *
     * @throws ConsumerConflictException if the group has live members
     * @throws ConsumerNotFoundException if the group, or the requested partition in it, does not exist
     * @throws TopicInvalidException     for an unknown position or a missing/negative offset
     */
    public GroupStatus resetOffsets(String tenantId, String topicName, String groupName, OffsetResetRequest request) {
        TopicUser user = user(tenantId);
        TopicMetadata topic = topic(user, topicName);
        GroupStatus current = group(tenantId, topicName, groupName);
        if (current.members() > 0)
            throw new ConsumerConflictException("Consumer group " + groupName
                    + " has live members. Stop them before resetting offsets.");

        String position = Optional.ofNullable(request.position()).orElse("earliest").toLowerCase(Locale.ROOT);
        List<ConsumerMetadata> rows = consumerMetadataRepository
                .findByUserIdAndTopicIdAndName(user.getId(), topic.getId(), groupName).stream()
                .filter(cm -> request.partition() == null || Objects.equals(cm.getPartitionId(), request.partition()))
                .toList();
        if (rows.isEmpty())
            throw new ConsumerNotFoundException("No partition " + request.partition() + " in consumer group " + groupName);

        for (ConsumerMetadata cm : rows) {
            PartitionStats ps = partitionStats(topicName, cm.getPartitionId(), false);
            long target = switch (position) {
                case "earliest" -> ps.earliestOffset() == null ? 0 : ps.earliestOffset() - 1;
                case "latest" -> ps.latestOffset() == null ? cm.getPartitionOffset() : ps.latestOffset();
                case "offset" -> {
                    if (request.offset() == null || request.offset() < 0)
                        throw new TopicInvalidException("A non-negative offset is required");
                    yield request.offset();
                }
                default -> throw new TopicInvalidException("Position must be earliest, latest or offset");
            };
            cm.setPartitionOffset(Math.max(0, target));
            cm.setLeaderBroker(null);
            cm.setUpdatedAt(OffsetDateTime.now());
        }
        consumerMetadataRepository.saveAll(rows);
        return group(tenantId, topicName, groupName);
    }

    // ---------------------------------------------------------------- live sessions

    /**
     * Snapshot of every partition assignment the broker holds in memory for the tenant, live or
     * stale, sorted by topic, group and partition. Does not check that the tenant exists; an
     * unknown tenant gives an empty list.
     */
    public List<LiveSession> sessions(String tenantId) {
        OffsetDateTime now = OffsetDateTime.now();
        LiveUser liveUser = activeUsers.get(tenantId);
        if (liveUser == null) return List.of();

        List<LiveSession> sessions = new ArrayList<>();
        new HashMap<>(liveUser.getTopics()).forEach((topicName, liveTopic) ->
                new HashMap<>(liveTopic.getConsumerGroups()).forEach((groupName, group) ->
                        new HashMap<>(group.getPartitions()).values().forEach(lp -> sessions.add(new LiveSession(
                                topicName,
                                groupName,
                                lp.getPartition(),
                                lp.getInstanceId(),
                                lp.getSession(),
                                Optional.ofNullable(lp.getOffset()).orElse(0L),
                                lp.getLastUpdated(),
                                Optional.ofNullable(lp.getTimeout()).orElse(300L),
                                isLive(lp, now))))));

        sessions.sort(Comparator.comparing(LiveSession::topic)
                .thenComparing(LiveSession::consumerGroup)
                .thenComparingInt(LiveSession::partition));
        return sessions;
    }
}
