package com.streamlite.broker.topic.dto;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamlite.broker.topic.exception.TopicInvalidException;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Getter;
import lombok.Setter;

import java.util.List;
import java.util.Optional;

/**
 * Request body for creating a topic ({@code POST /user/{tenantId}/topic/{topicName}}).
 *
 * Every field is optional; call {@link #sanitize()} to fill in defaults and validate limits
 * before handing the request to the service.
 */
@Schema(description = "Topic settings. Every field is optional; unset fields get their defaults.")
@Setter
@Getter
public class TopicRequest {

    @Schema(description = "Free-text description", example = "Order lifecycle events")
    private String description;
    /** Free-form environment label. Defaults to {@code dev}. */
    @Schema(description = "Environment label", defaultValue = "dev", example = "prod")
    private String environment;
    /** Number of partitions (one hypertable each). Defaults to 1, at most 100. */
    @Schema(description = "Number of partitions", defaultValue = "1", minimum = "1", maximum = "100", example = "3")
    private Integer partitions;
    /** Stored as metadata only; partitions are not replicated by the broker. Defaults to 2, at most 3. */
    @Schema(description = "Stored only; the broker does not replicate partitions", defaultValue = "2", maximum = "3")
    private Integer replicationFactor;
    /** Retention window in hours used when building the partitions. Defaults to 168 (7 days), at most 720. */
    @Schema(description = "Retention window in hours", defaultValue = "168", maximum = "720")
    private Integer retentionHours;
    /**
     * What a soft delete does: {@code delete} drops the partition tables, {@code compact} keeps the data
     * and moves the metadata to {@code deleted_topic_metadata}. Defaults to {@code delete}.
     */
    @Schema(description = "What a soft delete does: `delete` drops the data, `compact` keeps it and reserves the name",
            allowableValues = {"delete", "compact"}, defaultValue = "delete")
    private String cleanupPolicy;
    /** Partition layout. Only {@code classic} is supported, and it is the default. */
    @Schema(description = "Partition layout", allowableValues = {"classic"}, defaultValue = "classic")
    private String type;
    /** Stored as metadata only; messages are not validated against the schema. */
    @Schema(description = "Stored only; messages are not validated", example = "json")
    private String schemaType;
    /** Stored as metadata only; messages are not validated against the schema. */
    @Schema(description = "Stored only; messages are not validated")
    private JsonNode schemaDefinition;
    @Schema(description = "Owning team", example = "payments")
    private String ownerTeam;
    /** Defaults to an empty list. */
    @Schema(description = "Free-form tags", example = "[\"orders\", \"pii\"]")
    private List<String> tags;

    /**
     * Applies defaults to unset fields, then validates them in place.
     *
     * Only upper bounds are checked; zero or negative values are not rejected.
     *
     * @throws TopicInvalidException if the type or cleanup policy is unsupported, or a limit is exceeded
     */
    public void sanitize() {

        List<String> typeCollection = List.of("classic");
        List<String> cleanupPolicyCollection = List.of("compact", "delete");

        environment = Optional.ofNullable(environment).orElse("dev");
        partitions = Optional.ofNullable(partitions).orElse(1);
        replicationFactor = Optional.ofNullable(replicationFactor).orElse(2);
        retentionHours = Optional.ofNullable(retentionHours).orElse(168);
        cleanupPolicy = Optional.ofNullable(cleanupPolicy).orElse("delete");
        tags = Optional.ofNullable(tags).orElse(List.of());
        type = Optional.ofNullable(type).orElse("classic");

        if(!typeCollection.contains(type))
            throw new TopicInvalidException("Topic type supported for [" + String.join(",", typeCollection) + "]");
        if (partitions > 100)
            throw new TopicInvalidException("Max partitions per topic is 100");
        if(retentionHours > 720)
            throw new TopicInvalidException("Max retention period per topic is 720 hours");
        if(!cleanupPolicyCollection.contains(cleanupPolicy))
            throw new TopicInvalidException("Topic cleanup policy supported for [" + String.join(",", cleanupPolicyCollection) + "]");
        if(replicationFactor > 3)
            throw new TopicInvalidException("Max replication factor per topic is 3");
    }

}
