package com.streamlite.broker.partition;

import com.streamlite.broker.topic.exception.TopicInvalidException;

import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Where a topic's partition tables live.
 *
 * Every tenant gets its own PostgreSQL schema, {@code t_<user uuid without dashes>}, and a topic's
 * partitions are the tables {@code <topic>_partition_<n>} inside it. Two tenants can therefore use
 * the same topic name without their tables colliding. The schema is derived from the user's UUID
 * (not the tenant id) because tenant ids may contain dashes and capitals and be up to 64 characters,
 * which would need quoting and could exceed PostgreSQL's 63-character identifier limit.
 *
 * Classes that build, read or write partitions take the {@link #prefix} where they used to take the
 * bare topic name, and append {@code _partition_<n>} themselves.
 */
public final class PartitionTables {

    private static final Pattern TOPIC_NAME = Pattern.compile("[a-zA-Z0-9_]+");

    private PartitionTables() {
    }

    /** The tenant's schema, e.g. {@code t_c8a3d9abd8384a39b9386ad29959ab6d}. */
    public static String schema(UUID userId) {
        return "t_" + userId.toString().replace("-", "");
    }

    /**
     * Schema-qualified table name prefix for a topic, e.g. {@code t_c8a3….orders}.
     *
     * @throws TopicInvalidException if the topic name has characters other than letters, digits and
     *         underscores (it is concatenated into SQL)
     */
    public static String prefix(UUID userId, String topicName) {
        if (topicName == null || !TOPIC_NAME.matcher(topicName).matches())
            throw new TopicInvalidException("Invalid topic name: " + topicName);
        return schema(userId) + "." + topicName;
    }

    /** Schema-qualified name of one partition's table, e.g. {@code t_c8a3….orders_partition_0}. */
    public static String table(UUID userId, String topicName, int partition) {
        return prefix(userId, topicName) + "_partition_" + partition;
    }

    /** Name of a partition table before per-tenant schemas existed (in {@code public}); used only to migrate. */
    public static String legacyTable(String topicName, int partition) {
        return "public." + topicName + "_partition_" + partition;
    }
}
