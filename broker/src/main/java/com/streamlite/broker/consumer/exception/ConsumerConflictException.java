package com.streamlite.broker.consumer.exception;

import lombok.Getter;

/** Thrown when creating a consumer group that already exists for the topic. Mapped to HTTP 400 by the REST controller. */
@Getter
public class ConsumerConflictException extends RuntimeException {

    private final String message;

    public ConsumerConflictException(String message) {
        super(message);
        this.message = message;
    }
}
