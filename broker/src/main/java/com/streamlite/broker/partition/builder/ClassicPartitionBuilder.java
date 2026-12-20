package com.streamlite.broker.partition.builder;

import java.util.ArrayList;

/**
 * Builds partitions for the classic (append-only log) topic type.
 *
 * Each table holds {@code msg_offset} (a {@code BIGSERIAL} giving the per-partition offset),
 * {@code timestamp}, binary {@code msg_key}/{@code msg_value}, JSONB {@code msg_headers} and
 * {@code created_at}, with primary key {@code (msg_offset, timestamp)} and an index on
 * {@code timestamp}. Consumers read it strictly in offset order. Unlike the distinct type there
 * is no {@code msg_key} index, and unlike the priority type there is no {@code priority} column.
 */
public class ClassicPartitionBuilder extends BasePartitionBuilder {

    /**
     * Prepares the DDL for {@code count} partitions; nothing runs until {@link #build}.
     *
     * @param tablePrefix schema-qualified topic name ({@link com.streamlite.broker.partition.PartitionTables#prefix})
     * @param retention hours; chunks older than this are dropped by a TimescaleDB retention policy
     */
    public ClassicPartitionBuilder(String tablePrefix, Integer count, Integer retention) {

        for(int partition=0; partition<count; ++partition) {
            String partitionName = tablePrefix + "_" + "partition" + "_" + partition;
            String tableQuery = String.format("""
                    CREATE TABLE %s (
                        msg_offset      BIGSERIAL NOT NULL,
                        timestamp       TIMESTAMPTZ NOT NULL,
                        msg_key         BYTEA,
                        msg_value       BYTEA,
                        msg_headers     JSONB,
                        created_at      TIMESTAMPTZ DEFAULT NOW(),
                        PRIMARY KEY (msg_offset, timestamp)
                    );
                """, partitionName);
            String indexQuery = String.format("""
                    CREATE INDEX ON %s (timestamp);
                """, partitionName);
            String hyperTableQuery = String.format("""
                    SELECT create_hypertable('%s', 'timestamp');
                """, partitionName);
            String retentionQuery = String.format("""
                    SELECT add_retention_policy('%s', INTERVAL '%d hours');
                """, partitionName, retention);

            builderQueries.put(partition, new ArrayList<>());
            builderQueries.get(partition).add(tableQuery);
            builderQueries.get(partition).add(indexQuery);
            builderQueries.get(partition).add(hyperTableQuery);
            builderQueries.get(partition).add(retentionQuery);
        }

    }

}
