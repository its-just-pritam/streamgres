package com.streamlite.broker.topic.exception;

import lombok.Getter;

/**
 * An unexpected failure while creating or deleting a topic's metadata or partition tables.
 * {@link com.streamlite.broker.topic.controller.TopicManagerController} maps it to 500.
 *
 * The message is returned to the client, so it must never contain database details: pass the
 * underlying failure as the cause, where it reaches the logs only.
 */
@Getter
public class TopicGenericException extends RuntimeException {

    private final String message;

    public TopicGenericException(String message) {
        super(message);
        this.message = message;
    }

    public TopicGenericException(String message, Throwable cause) {
        super(message, cause);
        this.message = message;
    }
}
