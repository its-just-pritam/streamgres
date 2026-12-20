package com.streamlite.broker.partition.builder;

import java.util.ArrayList;

/**
 * Builds partitions for the priority topic type.
 *
 * The schema is the classic one plus an {@code INT priority} column (default 1) that is also part
 * of the primary key {@code (msg_offset, priority, timestamp)}. Readers return higher-priority
 * messages first instead of strict offset order; see
 * {@link com.streamlite.broker.partition.reading.PriorityPartitionReader}.
 */
public class PriorityPartitionBuilder extends BasePartitionBuilder {

    /**
     * Prepares the DDL for {@code count} partitions; nothing runs until {@link #build}.
     *
     * @param tablePrefix schema-qualified topic name ({@link com.streamlite.broker.partition.PartitionTables#prefix})
     * @param retention hours; chunks older than this are dropped by a TimescaleDB retention policy
     */
    public PriorityPartitionBuilder(String tablePrefix, Integer count, Integer retention) {

        for(int partition=0; partition<count; ++partition) {
            String partitionName = tablePrefix + "_" + "partition" + "_" + partition;
            String tableQuery = String.format("""
                    CREATE TABLE %s (
                        msg_offset      BIGSERIAL NOT NULL,
                        priority        INT NOT NULL DEFAULT 1,
                        timestamp       TIMESTAMPTZ NOT NULL,
                        msg_key         BYTEA,
                        msg_value       BYTEA,
                        msg_headers     JSONB,
                        created_at      TIMESTAMPTZ DEFAULT NOW(),
                        PRIMARY KEY (msg_offset, priority, timestamp)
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
