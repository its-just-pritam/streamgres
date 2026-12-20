package com.streamlite.broker.partition.ingestion;

import java.util.ArrayList;

/**
 * No-op ingestion for unrecognised partition types: {@link #ingest} succeeds without writing
 * anything, so the messages are silently dropped.
 */
public class NullPartitionIngestion extends BasePartitionIngestion {

    public NullPartitionIngestion() {
        ingestionQueries = new ArrayList<>();
    }

}
