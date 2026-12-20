package com.streamlite.broker.topic.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;

/**
 * Format of a topic's declared schema. Stored only; messages are not validated against it.
 *
 * Serialized and stored as its lowercase value (see {@link ValueEnum}).
 */
public enum SchemaType implements ValueEnum {

    /** Apache Avro schema. */
    AVRO("avro"),
    /** JSON Schema. */
    JSON("json"),
    /** Protocol Buffers schema. */
    PROTOBUF("protobuf");

    private final String value;

    SchemaType(String value) {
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
    public static SchemaType fromValue(String value) {
        return ValueEnum.parse(SchemaType.class, value, "Schema type");
    }

    /** Stores the constant as its lowercase value. */
    @Converter
    public static class JpaConverter implements AttributeConverter<SchemaType, String> {
        @Override
        public String convertToDatabaseColumn(SchemaType attribute) {
            return attribute == null ? null : attribute.getValue();
        }

        @Override
        public SchemaType convertToEntityAttribute(String dbData) {
            return fromValue(dbData);
        }
    }
}
