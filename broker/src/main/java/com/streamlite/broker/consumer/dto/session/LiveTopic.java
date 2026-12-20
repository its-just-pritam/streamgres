package com.streamlite.broker.consumer.dto.session;

import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;

/** Live consumer groups reading one topic for one tenant. Not thread-safe. */
@Getter
@Setter
public class LiveTopic {

    /** Consumer group name to its live assignments. */
    private Map<String , LiveConsumerGroup> consumerGroups;

    public LiveTopic() {
        this.consumerGroups = new HashMap<>();
    }
}
