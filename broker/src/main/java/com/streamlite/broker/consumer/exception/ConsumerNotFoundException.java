package com.streamlite.broker.consumer.exception;

import lombok.Getter;

/** Thrown when a consumer group (or one of its partition rows) does not exist. Mapped to HTTP 404 and gRPC {@code NOT_FOUND}. */
@Getter
public class ConsumerNotFoundException extends RuntimeException {

    private final String message;

    public ConsumerNotFoundException(String message) {
        super(message);
        this.message = message;
    }
}
