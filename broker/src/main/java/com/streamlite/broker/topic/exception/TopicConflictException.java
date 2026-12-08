package com.streamlite.broker.topic.exception;

import lombok.Getter;

/**
 * The topic name is already taken, by a live topic of the same user or by a soft-deleted topic.
 * {@link com.streamlite.broker.topic.controller.TopicManagerController} maps it to 400, not 409.
 */
@Getter
public class TopicConflictException extends RuntimeException {

    private final String message;

    public TopicConflictException(String message) {
        super(message);
        this.message = message;
    }
}
