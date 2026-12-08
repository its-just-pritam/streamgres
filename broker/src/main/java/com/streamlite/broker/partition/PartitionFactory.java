package com.streamlite.broker.partition;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Legacy generator for the DDL of a topic's partition tables.
 *
 * Superseded by the {@link com.streamlite.broker.partition.builder.BasePartitionBuilder} family,
 * which also supports rollback; topic creation no longer calls this class. Its {@code "basic"}
 * schema is the same as the classic partition schema.
 */
public class PartitionFactory {

    /**
     * Returns the SQL statements that create every partition table of a topic, in execution order.
     *
     * @param type partition type; only {@code "basic"} is recognised
     * @param count number of partitions, named {@code <topicName>_partition_<n>} for n in 0..count-1
     * @param retention retention window in hours
     * @return four statements per partition, or an empty list for any other type
     */
    public static List<String> buildConsumerQueries(String type, String topicName, Integer count, Integer retention) {
        if(Objects.equals(type, "basic"))
            return generateBasicPartitionQueries(topicName,count,retention);
        else
            return List.of();
    }

    /**
     * Builds, per partition, the table, a {@code timestamp} index, the hypertable conversion and a
     * one-off {@code drop_chunks} call for data older than {@code retention} hours.
     */
    private static List<String> generateBasicPartitionQueries(String topicName, Integer count, Integer retention) {

        List<String> queries = new ArrayList<>();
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

            queries.add(tableQuery);
            queries.add(indexQuery);
            queries.add(hyperTableQuery);
            queries.add(retentionQuery);
        }

        return queries;

    }

}
