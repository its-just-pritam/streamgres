package com.streamlite.broker.partition.ingestion;

import com.streamlite.broker.partition.exception.PartitionIngestionException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;

/**
 * Writes a batch of messages to one partition table.
 *
 * Instances are built per partition by
 * {@link com.streamlite.broker.partition.ingestion.factory.PartitionIngestionFactory}. Subclasses
 * either fill {@link #ingestionQueries} with ready-to-run SQL or override {@link #execute}.
 */
public abstract class BasePartitionIngestion {

    /** Complete SQL statements run by the default {@link #execute}; unused when it is overridden. */
    protected List<String> ingestionQueries;

    /**
     * Writes the batch once, in the caller's transaction.
     *
     * There is deliberately no retry here. The template shares JPA's data source, so these statements
     * join the caller's transaction, and PostgreSQL rejects every statement in a transaction after one
     * has failed ("current transaction is aborted"): a retry inside the same transaction cannot succeed.
     * A failure is thrown so the caller rolls the whole batch back; retrying, if wanted, belongs around
     * a new transaction.
     *
     * @throws PartitionIngestionException if the write fails, with the database error as its cause
     */
    public void ingest(JdbcTemplate datastoreTemplate) {
        try {
            execute(datastoreTemplate);
        } catch (Exception e) {
            throw new PartitionIngestionException("Failed to write messages to a partition", e);
        }
    }

    /**
     * Writes the messages to the partition. The default runs the prepared statements in
     * {@link #ingestionQueries}; implementations can override it to bind values as parameters.
     */
    protected void execute(JdbcTemplate datastoreTemplate) {
        for(String query: ingestionQueries) {
            datastoreTemplate.execute(query);
        }
    }

}
