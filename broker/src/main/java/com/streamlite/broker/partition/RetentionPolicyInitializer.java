package com.streamlite.broker.partition;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.DependsOn;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Gives every live topic's partition tables a TimescaleDB retention policy when the broker starts.
 *
 * Topics created before retention policies were added only got a one-off {@code drop_chunks} call
 * on an empty table, so their messages were never deleted. This adds the missing policy using the
 * topic's stored {@code retention_hours}; a table that already has a policy is left alone
 * ({@code if_not_exists}), so running it again changes nothing. Soft-deleted ({@code compact})
 * topics are not touched.
 *
 * It runs after {@link PartitionSchemaMigrator}, so the tables are already in their tenant's schema.
 */
@Slf4j
@Component
@DependsOn("partitionSchemaMigrator")
public class RetentionPolicyInitializer implements InitializingBean {

    private final JdbcTemplate jdbc;

    public RetentionPolicyInitializer(@Qualifier("datastoreTemplate") JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    private record Topic(UUID userId, String name, int partitions, int retentionHours) {
    }

    @Override
    public void afterPropertiesSet() {
        var topics = jdbc.query(
                "SELECT user_id, topic_name, partitions, COALESCE(retention_hours, 168) FROM topic_metadata",
                (rs, i) -> new Topic(rs.getObject(1, UUID.class), rs.getString(2), rs.getInt(3), rs.getInt(4)));

        int added = 0;
        for (Topic topic : topics) {
            if (!topic.name().matches("[a-zA-Z0-9_]+"))
                continue;
            for (int p = 0; p < topic.partitions(); p++) {
                String table = PartitionTables.table(topic.userId(), topic.name(), p);
                try {
                    Boolean exists = jdbc.queryForObject("SELECT to_regclass(?) IS NOT NULL", Boolean.class, table);
                    if (!Boolean.TRUE.equals(exists))
                        continue;
                    // add_retention_policy returns -1 (with a notice) when the table already has one
                    Integer job = jdbc.queryForObject(
                            "SELECT add_retention_policy(?::regclass, make_interval(hours => ?), if_not_exists => true)",
                            Integer.class, table, topic.retentionHours());
                    if (job != null && job >= 0)
                        added++;
                } catch (Exception e) {
                    log.error("Could not add a retention policy to {}: {}", table, e.getMessage());
                }
            }
        }
        if (added > 0)
            log.info("Added retention policies to {} existing partition tables", added);
    }
}
