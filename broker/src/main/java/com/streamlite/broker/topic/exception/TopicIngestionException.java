package com.streamlite.broker.topic.exception;

import lombok.Getter;

/**
 * A message in an ingestion batch is invalid, such as a blank payload.
 *
 * {@link com.streamlite.broker.topic.controller.TopicIngestionController} maps it to 400.
 */
@Getter
public class TopicIngestionException extends RuntimeException {

    private final String message;

    public TopicIngestionException(String message) {
        super(message);
        this.message = message;
    }
}
