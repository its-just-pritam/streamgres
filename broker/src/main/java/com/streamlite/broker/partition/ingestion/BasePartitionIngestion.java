package com.streamlite.broker.partition.ingestion;

import com.streamlite.broker.partition.exception.PartitionIngestionException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;

/**
 * Writes a batch of messages to one partition table, with retries.
 *
 * Instances are built per partition by
 * {@link com.streamlite.broker.partition.ingestion.factory.PartitionIngestionFactory}. Subclasses
 * either fill {@link #ingestionQueries} with ready-to-run SQL or override {@link #execute}.
 */
@Slf4j
public abstract class BasePartitionIngestion {

    /** Complete SQL statements run by the default {@link #execute}; unused when it is overridden. */
    protected List<String> ingestionQueries;

    /**
     * Writes the batch, retrying the whole batch on any exception.
     *
     * A call with {@code retryLimit = n} makes up to {@code n + 1} attempts. Each retry re-runs
     * every statement, so it relies on the caller's transaction to discard a partial write.
     *
     * @param retryLimit number of retries left after this attempt
     * @throws com.streamlite.broker.partition.exception.PartitionIngestionException if every attempt fails
     */
    public void ingest(JdbcTemplate datastoreTemplate, Integer retryLimit) {

        if(retryLimit < 0)
            throw new PartitionIngestionException("Failed to ingest message");

        try {
            execute(datastoreTemplate);
        } catch (Exception e) {
            log.error("Error ingesting: {}", e.getMessage(), e);
            log.info("Retry attempts left: {}", retryLimit);
            ingest(datastoreTemplate, retryLimit-1);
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
