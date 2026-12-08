package com.streamlite.broker.topic.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;

/**
 * What a soft delete of a topic does with its data.
 *
 * Serialized and stored as its lowercase value (see {@link ValueEnum}).
 */
public enum CleanupPolicy implements ValueEnum {

    /** Drop the partition tables and the metadata. */
    DELETE("delete"),
    /** Keep the data, move the metadata to {@code deleted_topic_metadata} and reserve the name. */
    COMPACT("compact");

    private final String value;

    CleanupPolicy(String value) {
        this.value = value;
    }

    @Override
    @JsonValue
    public String getValue() {
        return value;
    }

    /**
     * Parses a value case-insensitively; used by Jackson for request bodies.
     *
     * @throws com.streamlite.broker.topic.exception.TopicInvalidException if the value is unknown
     */
    @JsonCreator
    public static CleanupPolicy fromValue(String value) {
        return ValueEnum.parse(CleanupPolicy.class, value, "Topic cleanup policy");
    }

    /** Stores the constant as its lowercase value. */
    @Converter
    public static class JpaConverter implements AttributeConverter<CleanupPolicy, String> {
        @Override
        public String convertToDatabaseColumn(CleanupPolicy attribute) {
            return attribute == null ? null : attribute.getValue();
        }

        @Override
        public CleanupPolicy convertToEntityAttribute(String dbData) {
            return fromValue(dbData);
        }
    }
}
