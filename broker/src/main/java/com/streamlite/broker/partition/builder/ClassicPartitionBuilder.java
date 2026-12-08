package com.streamlite.broker.partition.builder;

import java.util.ArrayList;
import java.util.HashMap;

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
     * @param retention hours; passed to a one-off {@code drop_chunks} call at creation time
     */
    public ClassicPartitionBuilder(String topicName, Integer count, Integer retention) {

        builderQueries = new HashMap<>();
        rollbackQueries = new HashMap<>();

        for(int partition=0; partition<count; ++partition) {
            String partitionName = topicName + "_" + "partition" + "_" + partition;
            String tableQuery = String.format("""
                    CREATE TABLE IF NOT EXISTS %s (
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
                    SELECT drop_chunks('%s', INTERVAL '%d hours');
                """, partitionName, retention);

            builderQueries.put(partition, new ArrayList<>());
            builderQueries.get(partition).add(tableQuery);
            builderQueries.get(partition).add(indexQuery);
            builderQueries.get(partition).add(hyperTableQuery);
            builderQueries.get(partition).add(retentionQuery);
        }

        for (int partition=0; partition<count; ++partition) {
            String partitionName = topicName + "_" + "partition" + "_" + partition;
            String tableDropQuery = String.format("DROP TABLE IF EXISTS %s;", partitionName);
            rollbackQueries.put(partition, new ArrayList<>());
            rollbackQueries.get(partition).add(tableDropQuery);
        }

    }

}
