package com.streamlite.broker.consumer.dto.session;

import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;

/** Live partition assignments of one consumer group on one topic. Not thread-safe. */
@Getter
@Setter
public class LiveConsumerGroup {

    /** Partition id to its current assignment. Replaced wholesale on each rebalance. */
    private Map<Integer, LivePartition> partitions;

    public LiveConsumerGroup() {
        this.partitions = new HashMap<>();
    }
}
