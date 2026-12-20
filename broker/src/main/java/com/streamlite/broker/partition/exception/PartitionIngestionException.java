package com.streamlite.broker.partition.exception;

import lombok.Getter;

/**
 * Thrown when a batch of messages could not be written to a partition. The database error is the cause.
 * {@code TopicIngestionService} rolls back its transaction on this exception.
 */
@Getter
public class PartitionIngestionException extends RuntimeException {

    private final String message;

    public PartitionIngestionException(String message) {
        super(message);
        this.message = message;
    }

    public PartitionIngestionException(String message, Throwable cause) {
        super(message, cause);
        this.message = message;
    }
}
