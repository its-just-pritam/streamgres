package com.streamlite.broker.partition.builder;

import java.util.ArrayList;

/**
 * Builds partitions for the distinct (latest value per key) topic type.
 *
 * The schema is the same as the classic type plus an index on {@code msg_key}. All writes are
 * still stored; deduplication happens at read time in
 * {@link com.streamlite.broker.partition.reading.DistinctPartitionReader}, which returns only
 * the newest message per key, and the key index supports that lookup.
 */
public class DistinctPartitionBuilder extends BasePartitionBuilder {

    /**
     * Prepares the DDL for {@code count} partitions; nothing runs until {@link #build}.
     *
     * @param tablePrefix schema-qualified topic name ({@link com.streamlite.broker.partition.PartitionTables#prefix})
     * @param retention hours; chunks older than this are dropped by a TimescaleDB retention policy
     */
    public DistinctPartitionBuilder(String tablePrefix, Integer count, Integer retention) {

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
            String msgKeyIndexQuery = String.format("""
                    CREATE INDEX ON %s (msg_key);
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
            builderQueries.get(partition).add(msgKeyIndexQuery);
            builderQueries.get(partition).add(hyperTableQuery);
            builderQueries.get(partition).add(retentionQuery);
        }

    }

}
