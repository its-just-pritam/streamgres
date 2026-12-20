package com.streamlite.broker.consumer.dto.session;

import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;

/** Root of a tenant's live assignment tree in {@link com.streamlite.broker.consumer.ConsumerConnections#activeListeners}. Not thread-safe. */
@Getter
@Setter
public class LiveListener {

    /** Topic name to the consumer groups currently reading it. */
    private Map<String, LiveTopic> topics;

    public LiveListener() {
        this.topics = new HashMap<>();
    }
}
