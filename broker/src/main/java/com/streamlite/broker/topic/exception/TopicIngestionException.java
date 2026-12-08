package com.streamlite.broker.topic.exception;

import lombok.Getter;

/**
 * A message in an ingestion batch is invalid, such as a blank payload.
 *
 * No handler maps it to a status, so it surfaces as Spring's default 500 response.
 */
@Getter
public class TopicIngestionException extends RuntimeException {

    private final String message;

    public TopicIngestionException(String message) {
        super(message);
        this.message = message;
    }
}
