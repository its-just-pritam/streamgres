package com.streamlite.broker.consumer.dto;

import com.streamlite.broker.topic.model.TopicType;

import java.util.UUID;

/**
 * What reading a consumer group's next batch needs, resolved in one query: the owning user's id
 * (which names the partition tables), the topic's type (which selects the reader) and the group's
 * committed offset on the partition.
 */
public record ConsumerReadTarget(UUID userId, TopicType type, Long offset) {
}
