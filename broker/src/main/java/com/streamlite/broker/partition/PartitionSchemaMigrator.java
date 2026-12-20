package com.streamlite.broker.partition;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Moves partition tables created before per-tenant schemas existed into their owner's schema when
 * the broker starts, before it takes requests.
 *
 * Older brokers created {@code public.<topic>_partition_<n>} for every tenant, so two tenants could
 * not use the same topic name. For each topic in {@code topic_metadata} or
 * {@code deleted_topic_metadata}, its tables still in {@code public} are moved with
 * {@code ALTER TABLE … SET SCHEMA}, which keeps the rows, the offset sequence, the indexes and the
 * hypertable. Each topic is moved in its own transaction under an advisory lock, so brokers starting
 * at the same time do not race; a topic already moved is skipped, so running again changes nothing.
 *
 * A legacy name that more than one user's topic could own is left where it is and logged as an
 * error: the broker cannot tell whose data it is, and those topics stay unreadable until an operator
 * moves the tables by hand.
 */
@Slf4j
@Component
public class PartitionSchemaMigrator implements InitializingBean {

    /** Arbitrary key for {@code pg_advisory_xact_lock}, shared by all brokers. */
    private static final long LOCK_KEY = 0x5354524d53434831L;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    public PartitionSchemaMigrator(@Qualifier("datastoreTemplate") JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
    }

    private record Owner(UUID userId, String topicName, int partitions) {
    }

    @Override
    public void afterPropertiesSet() {
        List<Owner> owners = jdbc.query("""
                SELECT user_id, topic_name, partitions FROM topic_metadata
                UNION ALL
                SELECT user_id, topic_name, partitions FROM deleted_topic_metadata
                """, (rs, i) -> new Owner(rs.getObject(1, UUID.class), rs.getString(2), rs.getInt(3)));

        Map<String, List<Owner>> byName = owners.stream().collect(Collectors.groupingBy(Owner::topicName));
        int moved = 0;
        for (Map.Entry<String, List<Owner>> entry : byName.entrySet()) {
            if (!entry.getKey().matches("[a-zA-Z0-9_]+"))
                continue;   // never created a table: names are validated before any DDL
            List<UUID> users = entry.getValue().stream().map(Owner::userId).distinct().toList();
            int partitions = entry.getValue().stream().mapToInt(Owner::partitions).max().orElse(0);
            if (!hasLegacyTables(entry.getKey(), partitions))
                continue;
            if (users.size() > 1) {
                log.error("Partition tables public.{}_partition_* could belong to any of users {}; left in place. "
                        + "Move them to the owner's schema (t_<user id without dashes>) by hand.", entry.getKey(), users);
                continue;
            }
            moved += migrate(users.getFirst(), entry.getKey(), partitions);
        }
        if (moved > 0)
            log.info("Moved {} legacy partition tables into per-tenant schemas", moved);
    }

    private boolean hasLegacyTables(String topicName, int partitions) {
        for (int p = 0; p < partitions; p++)
            if (exists(PartitionTables.legacyTable(topicName, p)))
                return true;
        return false;
    }

    private boolean exists(String qualifiedTable) {
        return Boolean.TRUE.equals(jdbc.queryForObject("SELECT to_regclass(?) IS NOT NULL", Boolean.class, qualifiedTable));
    }

    /** Moves one topic's legacy tables; returns how many were moved. */
    private int migrate(UUID userId, String topicName, int partitions) {
        String schema = PartitionTables.schema(userId);
        Integer count = tx.execute(status -> {
            jdbc.queryForObject("SELECT pg_advisory_xact_lock(?)", Object.class, LOCK_KEY);
            jdbc.execute("CREATE SCHEMA IF NOT EXISTS " + schema);
            int n = 0;
            for (int p = 0; p < partitions; p++) {
                String legacy = PartitionTables.legacyTable(topicName, p);
                if (!exists(legacy))
                    continue;
                if (exists(PartitionTables.table(userId, topicName, p))) {
                    log.error("Both {} and {} exist; left the legacy table in place", legacy,
                            PartitionTables.table(userId, topicName, p));
                    continue;
                }
                jdbc.execute("ALTER TABLE " + legacy + " SET SCHEMA " + schema);
                n++;
            }
            return n;
        });
        log.info("Moved {} partition tables of topic {} into schema {}", count, topicName, schema);
        return count == null ? 0 : count;
    }
}
