package com.streamlite.broker.partition.builder;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Async;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Creates the physical tables backing a topic's partitions.
 *
 * Each partition is a TimescaleDB hypertable named {@code <topic>_partition_<n>}, partitioned on
 * the message {@code timestamp}. Subclasses fill {@link #builderQueries} with the DDL for each
 * partition and {@link #rollbackQueries} with the statements that undo it; the partition type
 * decides the table schema and indexes.
 */
public abstract class BasePartitionBuilder {

    /** DDL to run for each partition index, in order. */
    protected Map<Integer, List<String>> builderQueries;
    /** Statements that remove what {@link #builderQueries} created, keyed by partition index. */
    protected Map<Integer, List<String>> rollbackQueries;

    /**
     * Runs the DDL for every partition.
     *
     * Statements are executed one by one with no surrounding transaction. If any of them fails,
     * the partitions created so far and the one that failed are dropped via {@link #rollback}, and
     * the original exception is rethrown.
     *
     * @param datastoreTemplate template for the partition datastore
     */
    public void build(JdbcTemplate datastoreTemplate) {

        AtomicInteger current = new AtomicInteger(0);
        try {
            builderQueries.forEach((partition, queries) -> {
                for (String query: queries) {
                    datastoreTemplate.execute(query);
                }
                current.incrementAndGet();
            });
        } catch (Exception e) {
            rollback(datastoreTemplate, current.get());
            throw e;
        }

    }

    /**
     * Runs the rollback statements for partitions {@code currentPartition} down to 0.
     *
     * Note: {@code @Async} has no effect here because the method is called on {@code this}, so the
     * rollback runs synchronously before {@link #build} rethrows.
     *
     * @param currentPartition highest partition index to roll back
     */
    @Async
    protected void rollback(JdbcTemplate datastoreTemplate, Integer currentPartition) {
        for(int i = currentPartition; i>=0; --i) {
            for(String query: rollbackQueries.get(i)) {
                datastoreTemplate.execute(query);
            }
        }
    }

}
