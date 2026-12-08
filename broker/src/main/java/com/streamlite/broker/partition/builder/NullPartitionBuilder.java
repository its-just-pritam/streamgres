package com.streamlite.broker.partition.builder;

import java.util.ArrayList;
import java.util.HashMap;

/**
 * No-op builder used for unrecognised partition types: {@link #build} creates no tables.
 */
public class NullPartitionBuilder extends BasePartitionBuilder {

    public NullPartitionBuilder() {
        builderQueries = new HashMap<>();
        rollbackQueries = new HashMap<>();
    }

}
