package com.streamlite.broker.partition.builder;

import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Creates the physical tables backing a topic's partitions.
 *
 * Each partition is a TimescaleDB hypertable named {@code <prefix>_partition_<n>}, partitioned on
 * the message {@code timestamp}, where the prefix is the schema-qualified topic name from
 * {@link com.streamlite.broker.partition.PartitionTables#prefix}. Subclasses fill {@link #builderQueries}
 * with the DDL for each partition; the partition type decides the table schema and indexes. Every
 * partition also gets a TimescaleDB retention policy, a background job that drops chunks older than
 * the topic's retention.
 */
public abstract class BasePartitionBuilder {

    /** DDL to run for each partition index, in ascending partition order. */
    protected final SortedMap<Integer, List<String>> builderQueries = new TreeMap<>();

    /**
     * Runs the DDL for every partition, in order.
     *
     * This does not undo anything on failure: call it inside a transaction (PostgreSQL DDL,
     * {@code create_hypertable} and {@code add_retention_policy} are all transactional), so a failure
     * rolls back every table created so far. The first statement of each partition creates its table
     * and fails if the table already exists.
     *
     * @param datastoreTemplate template for the partition datastore, bound to the caller's transaction
     */
    public void build(JdbcTemplate datastoreTemplate) {
        builderQueries.values().forEach(queries -> queries.forEach(datastoreTemplate::execute));
    }

}
