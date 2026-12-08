package com.streamlite.broker.partition.exception;

import lombok.Getter;

/**
 * Thrown when a batch of messages could not be written to a partition after all retries.
 * {@code TopicIngestionService} rolls back its transaction on this exception.
 */
@Getter
public class PartitionIngestionException extends RuntimeException {

    private final String message;

    public PartitionIngestionException(String message) {
        super(message);
        this.message = message;
    }
}
