package com.streamlite.broker.topic.exception;

import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.Getter;

/**
 * A topic name or creation request failed validation. Mapped to 400 by
 * {@link com.streamlite.broker.topic.controller.TopicManagerController}.
 */
@Getter
public class TopicInvalidException extends RuntimeException {

    private final String message;

    public TopicInvalidException(String message) {
        super(message);
        this.message = message;
    }
}
