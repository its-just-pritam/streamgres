package com.streamlite.broker.openapi;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * Shape of the error body returned by the web-console endpoints, {@code {"error": message}}.
 *
 * Used only to describe that body in the OpenAPI spec; the controllers build it as a map.
 */
@Schema(name = "ErrorResponse", description = "Error returned by the web-console endpoints")
public record ErrorResponse(
        @Schema(description = "Human-readable error message", example = "Topic orders not found!")
        String error) {}
