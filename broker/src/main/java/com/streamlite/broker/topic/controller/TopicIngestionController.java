package com.streamlite.broker.topic.controller;

import com.streamlite.broker.auth.AuthSupport;
import com.streamlite.broker.openapi.OpenApiConfiguration;
import com.streamlite.broker.platform.PerformanceMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import com.streamlite.broker.topic.dto.TopicIngestionRequest;
import com.streamlite.broker.topic.dto.TopicRequest;
import com.streamlite.broker.topic.exception.TopicConflictException;
import com.streamlite.broker.topic.exception.TopicGenericException;
import com.streamlite.broker.topic.exception.TopicInvalidException;
import com.streamlite.broker.topic.exception.TopicIngestionException;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.topic.service.TopicIngestionService;
import com.streamlite.broker.topic.service.TopicManagerService;
import com.streamlite.broker.user.exception.UserNotFoundException;
import io.swagger.v3.oas.annotations.Operation;
import lombok.extern.slf4j.Slf4j;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * REST endpoint for producing messages to a topic, under {@code /user/{tenantId}}.
 */
@Slf4j
@RestController
@RequestMapping("/user/{tenantId}")
@Tag(name = OpenApiConfiguration.TAG_INGESTION)
public class TopicIngestionController {

    private final TopicIngestionService topicIngestionService;
    private final MeterRegistry meterRegistry;

    public TopicIngestionController(
            @Autowired
            TopicIngestionService topicIngestionService,
            MeterRegistry meterRegistry) {
        this.topicIngestionService = topicIngestionService;
        this.meterRegistry = meterRegistry;
    }

    /**
     * Checks that a request was authenticated for {@code tenantId}.
     *
     * Compares the path tenant with the tenant {@link com.streamlite.broker.auth.ClientAuthInterceptor}
     * authenticated the request as, and returns 200 with {@code {"client", "message"}} when they match,
     * 400 otherwise.
     */
    @Operation(
            summary = "Check producer credentials",
            description = "Verifies the client secret, signed-request headers or session for the tenant and echoes the authenticated client.",
            security = {
                    @SecurityRequirement(name = OpenApiConfiguration.CLIENT_SECRET),
                    @SecurityRequirement(name = OpenApiConfiguration.SIGNED_REQUEST),
                    @SecurityRequirement(name = OpenApiConfiguration.SESSION)
            },
            parameters = {
                    @Parameter(name = "X-Tenant-Id", in = ParameterIn.HEADER, description = "Signed requests only: tenant id the request is signed for"),
                    @Parameter(name = "X-Timestamp", in = ParameterIn.HEADER, description = "Signed requests only: timestamp included in the signed string")
            })
    @ApiResponse(responseCode = "200", description = "Signature valid and tenant matches the path",
            content = @Content(mediaType = "application/json",
                    examples = @ExampleObject(value = "{\"client\": \"acme\", \"message\": \"Authorized!\"}")))
    @ApiResponse(responseCode = "400", description = "Authenticated tenant does not match the path tenant", content = @Content)
    @ApiResponse(responseCode = "401", description = "Missing or invalid credentials", content = @Content)
    @ApiResponse(responseCode = "403", description = "Credentials belong to another tenant", content = @Content)
    @GetMapping("/test")
    public ResponseEntity<?> getData(
            @Parameter(hidden = true) HttpServletRequest request,
            @Parameter(description = "Tenant id") @PathVariable String tenantId) {
        String client = String.valueOf(request.getAttribute(AuthSupport.TENANT_ATTRIBUTE));
        if(!Objects.equals(tenantId, client))
            return ResponseEntity.badRequest().build();

        return ResponseEntity.ok(Map.of("client", client, "message", "Authorized!"));
    }

    /**
     * Appends a batch of messages to a topic.
     *
     * Each message is routed to a partition by hashing its key, and each partition's share of the batch
     * is written in one batch insert. Returns 202 with an empty body once all partitions have been
     * written; the messages are then readable by consumers.
     *
     * Requires the tenant's client secret in {@code X-Client-Secret}, or a console session for the same
     * tenant (see {@link com.streamlite.broker.auth.ClientAuthInterceptor}); 401 or 403 otherwise.
     *
     * Errors: 404 if the user or topic does not exist; 400 if the body cannot be parsed, a message is
     * blank or headers are invalid; 500 with a generic message for any other failure, such as a partition
     * write that fails (details are logged, never returned). The batch is written in one
     * transaction, so on failure none of it is stored.
     *
     * @param topicIngestionRequestList the messages, in a JSON array
     */
    @Operation(
            summary = "Produce messages",
            security = {
                    @SecurityRequirement(name = OpenApiConfiguration.CLIENT_SECRET),
                    @SecurityRequirement(name = OpenApiConfiguration.SESSION)
            },
            description = """
                    Requires the tenant's client secret in the `X-Client-Secret` header (or a console session). \
                    Appends a batch of messages to the topic. Each message is routed to a partition by hashing its \
                    key (a message without a key goes to a random partition). The whole batch is written in one \
                    transaction: on failure, none of it is stored. On `202` the messages are readable by consumers.""")
    @io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "Messages to produce",
            content = @Content(mediaType = "application/json",
                    array = @ArraySchema(schema = @Schema(implementation = TopicIngestionRequest.class)),
                    examples = @ExampleObject(value = """
                            [
                              {"messageKey": "order-42", "message": "{\\"status\\":\\"paid\\"}", "headers": {"source": "checkout"}},
                              {"message": "no key, random partition"}
                            ]""")))
    @ApiResponse(responseCode = "202", description = "Batch written", content = @Content)
    @ApiResponse(responseCode = "400", description = "Body is not valid JSON, a message is blank, or headers are invalid", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "401", description = "Missing or invalid client secret", content = @Content(mediaType = "application/json"))
    @ApiResponse(responseCode = "403", description = "Session belongs to another tenant", content = @Content(mediaType = "application/json"))
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "500", description = "Write failed; nothing was stored. Details are in the broker log", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @PostMapping("/ingest/{topicName}")
    public ResponseEntity<String> ingestMessage(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic to produce to") @PathVariable String topicName,
            @RequestBody List<TopicIngestionRequest> topicIngestionRequestList) {
        // Timed per tenant for the console's Performance page; a rejected batch counts as a failure
        Timer.Sample sample = Timer.start(meterRegistry);
        boolean success = false;
        try {
            for(TopicIngestionRequest topicIngestionRequest: topicIngestionRequestList)
                topicIngestionRequest.sanitize(topicName);

            topicIngestionService.ingest(tenantId,topicName,topicIngestionRequestList);
            success = true;
            // The topic exists: register its failure and refusal series at zero, so the first one is counted
            PerformanceMetrics.prepare(meterRegistry, tenantId, topicName);
        } finally {
            sample.stop(PerformanceMetrics.ingestTimer(meterRegistry, tenantId, topicName, success));
        }
        return ResponseEntity.accepted().build();
    }

    /** Maps an invalid message in the batch (such as a blank payload) to 400. */
    @ExceptionHandler(TopicIngestionException.class)
    public ResponseEntity<Object> handleError(TopicIngestionException ex) {
        return ResponseEntity.badRequest().body(ex.getMessage());
    }

    /** Maps headers that cannot be stored as JSON to 400. */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Object> handleError(IllegalArgumentException ex) {
        log.warn("Rejected ingestion batch: {}", ex.toString());
        return ResponseEntity.badRequest().body("Invalid message headers");
    }

    /**
     * Maps any other failure, such as a failed partition write, to 500. The
     * details stay in the broker log: they can contain SQL and table names.
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Object> handleError(Exception ex) {
        log.error("Ingestion failed", ex);
        return ResponseEntity.internalServerError().body("Failed to write messages. See the broker logs.");
    }

    /** Maps a missing topic to 404 with the error message as body. */
    @ExceptionHandler(TopicNotFoundException.class)
    public ResponseEntity<Object> handleError(TopicNotFoundException ex) {
        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(ex.getMessage());
    }

    /** Maps an unknown tenant to 404 with the error message as body. */
    @ExceptionHandler(UserNotFoundException.class)
    public ResponseEntity<Object> handleError(UserNotFoundException ex) {
        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(ex.getMessage());
    }

    /** Maps a malformed JSON body to 400. The parser's own message names internal classes, so it is only logged. */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Object> handleError(HttpMessageNotReadableException ex) {
        log.debug("Unreadable ingestion body: {}", ex.getMessage());
        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body("Request body must be a JSON array of messages");
    }

}