package com.streamlite.broker.topic.model;

import com.streamlite.broker.topic.exception.TopicInvalidException;

import java.util.Arrays;
import java.util.stream.Collectors;

/**
 * An enum whose constants have a lowercase wire and database value, such as {@code classic}.
 *
 * The value is what the REST API accepts and returns, and what the {@code topic_metadata} CHECK
 * constraints allow, so the Java constant names can follow normal naming.
 */
public interface ValueEnum {

    /** The value used in JSON and in the database. */
    String getValue();

    /**
     * Finds the constant with the given value, ignoring case.
     *
     * @param label used in the error message, e.g. {@code "Topic type"}
     * @return the constant, or {@code null} when {@code value} is {@code null}
     * @throws TopicInvalidException if no constant has that value
     */
    static <E extends Enum<E> & ValueEnum> E parse(Class<E> type, String value, String label) {
        if (value == null)
            return null;
        for (E constant : type.getEnumConstants())
            if (constant.getValue().equalsIgnoreCase(value.trim()))
                return constant;
        String allowed = Arrays.stream(type.getEnumConstants()).map(ValueEnum::getValue).collect(Collectors.joining(","));
        throw new TopicInvalidException(label + " supported for [" + allowed + "]");
    }
}
