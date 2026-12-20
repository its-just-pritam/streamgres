package com.streamlite.broker.user.exception;

import lombok.Getter;

/**
 * No user is registered for the given tenant id. Topic controllers map it to 404.
 */
@Getter
public class UserNotFoundException extends RuntimeException {

    private final String message;

    public UserNotFoundException(String message) {
        super(message);
        this.message = message;
    }
}
