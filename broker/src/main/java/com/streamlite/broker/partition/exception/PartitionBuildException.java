package com.streamlite.broker.partition.exception;

import lombok.Getter;

/** Signals that a topic's partition tables could not be created. Not currently thrown anywhere. */
@Getter
public class PartitionBuildException extends RuntimeException {

    private final String message;

    public PartitionBuildException(String message) {
        super(message);
        this.message = message;
    }
}
