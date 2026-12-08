package com.streamlite.broker.topic.controller;

import com.streamlite.broker.openapi.OpenApiConfiguration;
import com.streamlite.broker.topic.dto.TopicIngestionRequest;
import com.streamlite.broker.topic.dto.TopicRequest;
import com.streamlite.broker.topic.exception.TopicConflictException;
import com.streamlite.broker.topic.exception.TopicGenericException;
import com.streamlite.broker.topic.exception.TopicInvalidException;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.topic.service.TopicIngestionService;
import com.streamlite.broker.topic.service.TopicManagerService;
import com.streamlite.broker.user.exception.UserNotFoundException;
import io.swagger.v3.oas.annotations.Operation;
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
@RestController
@RequestMapping("/user/{tenantId}")
@Tag(name = OpenApiConfiguration.TAG_INGESTION)
public class TopicIngestionController {

    private final TopicIngestionService topicIngestionService;

    public TopicIngestionController(
            @Autowired
            TopicIngestionService topicIngestionService) {
        this.topicIngestionService = topicIngestionService;
    }

    /**
     * Checks that a request was authenticated for {@code tenantId}.
     *
     * Compares the path tenant with the {@code X-Tenant-Id} request attribute and returns 200 with
     * {@code {"client", "message"}} when they match, 400 otherwise. Note that
     * {@link com.streamlite.broker.auth.ClientAuthInterceptor} verifies the header but does not set that
     * attribute.
     */
    @Operation(
            summary = "Check request signing",
            description = "Verifies the signed-request headers for the tenant and echoes the authenticated client.",
            security = @SecurityRequirement(name = OpenApiConfiguration.SIGNED_REQUEST),
            parameters = {
                    @Parameter(name = "X-Tenant-Id", in = ParameterIn.HEADER, required = true, description = "Tenant id the request is signed for"),
                    @Parameter(name = "X-Timestamp", in = ParameterIn.HEADER, required = true, description = "Timestamp included in the signed string")
            })
    @ApiResponse(responseCode = "200", description = "Signature valid and tenant matches the path",
            content = @Content(mediaType = "application/json",
                    examples = @ExampleObject(value = "{\"client\": \"acme\", \"message\": \"Authorized!\"}")))
    @ApiResponse(responseCode = "400", description = "Authenticated tenant does not match the path tenant", content = @Content)
    @ApiResponse(responseCode = "401", description = "Missing headers or invalid signature", content = @Content)
    @ApiResponse(responseCode = "404", description = "Unknown tenant", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @GetMapping("/test")
    public ResponseEntity<?> getData(
            @Parameter(hidden = true) HttpServletRequest request,
            @Parameter(description = "Tenant id") @PathVariable String tenantId) {
        String client = String.valueOf(request.getAttribute("X-Tenant-Id"));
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
     * Errors: 404 if the user or topic does not exist, 400 if the body cannot be parsed, and 500 with the
     * error message for any other failure, such as a partition write that still fails after retries.
     * A blank message is rejected before anything is written, with a 500. The batch is written in one
     * transaction, so on failure none of it is stored.
     *
     * @param topicIngestionRequestList the messages, in a JSON array
     */
    @Operation(
            summary = "Produce messages",
            description = """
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
    @ApiResponse(responseCode = "400", description = "Body is not valid JSON", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "500", description = "Write failed after retries, or a message is blank", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @PostMapping("/ingest/{topicName}")
    public ResponseEntity<String> ingestMessage(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic to produce to") @PathVariable String topicName,
            @RequestBody List<TopicIngestionRequest> topicIngestionRequestList) {
        for(TopicIngestionRequest topicIngestionRequest: topicIngestionRequestList)
            topicIngestionRequest.sanitize(topicName);

        try {
            topicIngestionService.ingest(tenantId,topicName,topicIngestionRequestList);
            return ResponseEntity.accepted().build();
        } catch (Exception e) {
            if(e instanceof UserNotFoundException)
                throw e;
            else if(e instanceof TopicNotFoundException)
                throw e;
            else
                return ResponseEntity.internalServerError().body(e.getMessage());
        }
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

    /** Maps a malformed JSON body to 400 with the parser's message as body. */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Object> handleError(HttpMessageNotReadableException ex) {
        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(ex.getMessage());
    }

}