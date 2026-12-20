package com.streamlite.broker.topic.dto;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamlite.broker.topic.exception.TopicIngestionException;
import com.vladmihalcea.hibernate.util.StringUtils;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Getter;
import lombok.Setter;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * One message in an ingestion batch ({@code POST /user/{tenantId}/ingest/{topicName}}).
 */
@Schema(description = "One message to produce")
@Setter
@Getter
public class TopicIngestionRequest {

    /**
     * Partitioning key. Messages with the same key land on the same partition; a {@code null} key
     * picks a random partition.
     */
    @Schema(description = "Partitioning key: messages with the same key go to the same partition; without a key, a random partition",
            nullable = true, example = "order-42")
    private String messageKey;
    /** Message payload, stored as UTF-8 bytes. Must not be blank. */
    @Schema(description = "Payload; must not be blank", requiredMode = Schema.RequiredMode.REQUIRED, example = "{\"status\":\"paid\"}")
    private String message;
    /** Event time; becomes the hypertable time column. Defaults to the time of ingestion. */
    @Schema(description = "Event time; defaults to the time of ingestion")
    private OffsetDateTime timestamp;
    /** Optional headers, stored as a JSON object. */
    @Schema(description = "Optional string headers", example = "{\"source\": \"checkout\"}")
    private Map<String, String> headers;
    /** Defaults to 1 when unset. Not persisted by {@code classic} partitions. */
    @Schema(description = "Ignored by `classic` topics", defaultValue = "1")
    private Integer priority;

    /**
     * Defaults the timestamp to now and checks that the message has content.
     *
     * @param topicName used only in the error message
     * @throws TopicIngestionException if the message is null or blank
     */
    public void sanitize(String topicName) {

        timestamp = Optional.ofNullable(timestamp).orElse(OffsetDateTime.now());
        if(StringUtils.isBlank(message))
            throw new TopicIngestionException("Invalid message for topic " + topicName);

    }

}
