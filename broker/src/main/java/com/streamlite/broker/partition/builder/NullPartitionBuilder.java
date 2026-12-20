package com.streamlite.broker.partition.builder;

/**
 * No-op builder used for unrecognised partition types: {@link #build} creates no tables.
 */
public class NullPartitionBuilder extends BasePartitionBuilder {

    public NullPartitionBuilder() {
    }

}
