package com.streamlite.broker.topic.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;

/**
 * Layout of a topic's partition tables, which decides how messages are stored and read back.
 *
 * Serialized and stored as its lowercase value (see {@link ValueEnum}).
 */
public enum TopicType implements ValueEnum {

    /** Append-only, read in offset order. The only type currently enabled. */
    CLASSIC("classic"),
    /** Keeps every message but serves only the newest per key. Not wired up yet. */
    DISTINCT("distinct"),
    /** Messages carry a priority and are read highest priority first. Not wired up yet. */
    PRIORITY("priority");

    private final String value;

    TopicType(String value) {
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
    public static TopicType fromValue(String value) {
        return ValueEnum.parse(TopicType.class, value, "Topic type");
    }

    /** Stores the constant as its lowercase value. */
    @Converter
    public static class JpaConverter implements AttributeConverter<TopicType, String> {
        @Override
        public String convertToDatabaseColumn(TopicType attribute) {
            return attribute == null ? null : attribute.getValue();
        }

        @Override
        public TopicType convertToEntityAttribute(String dbData) {
            return fromValue(dbData);
        }
    }
}
