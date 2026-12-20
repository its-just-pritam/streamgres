package com.streamlite.broker.topic.exception;

import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import org.springframework.http.HttpStatus;

/**
 * The topic does not exist for the user. Topic controllers map it to 404.
 */
@Getter
public class TopicNotFoundException extends RuntimeException {

    private final String message;

    public TopicNotFoundException(String message) {
        super(message);
        this.message = message;
    }
}
