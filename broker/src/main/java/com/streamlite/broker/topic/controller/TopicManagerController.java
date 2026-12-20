package com.streamlite.broker.topic.controller;

import com.streamlite.broker.openapi.OpenApiConfiguration;
import com.streamlite.broker.topic.dto.TopicRequest;
import com.streamlite.broker.topic.exception.TopicConflictException;
import com.streamlite.broker.topic.exception.TopicGenericException;
import com.streamlite.broker.topic.exception.TopicInvalidException;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.topic.service.TopicManagerService;
import com.streamlite.broker.user.exception.UserNotFoundException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * REST endpoints for managing a user's topics, under {@code /user/{tenantId}/topic}.
 *
 * Errors are returned as plain-text messages: 404 for an unknown user or topic, 400 for an invalid
 * request or a name conflict, 500 for a failure while changing metadata or partition tables.
 */
@RestController
@RequestMapping("/user/{tenantId}/topic")
@Tag(name = OpenApiConfiguration.TAG_TOPICS)
public class TopicManagerController {

    private final TopicManagerService topicManagerService;

    public TopicManagerController(
            @Autowired
            TopicManagerService topicManagerService) {
        this.topicManagerService = topicManagerService;
    }

    /**
     * Returns a topic's metadata. 200 on success, 404 if the user or topic does not exist.
     * Soft-deleted topics are not found.
     */
    @Operation(summary = "Get a topic", description = "Returns the topic's configuration. Soft-deleted topics are not found.")
    @ApiResponse(responseCode = "200", description = "Topic metadata")
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @GetMapping("/{topicName}")
    public ResponseEntity<TopicMetadata> getTopic(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName) {
        TopicMetadata topicMetadata = topicManagerService.getTopic(topicName,tenantId);
        return ResponseEntity.ok(topicMetadata);
    }

    /**
     * Lists the user's live topics. 200 with a possibly empty list, 404 if the user does not exist.
     */
    @Operation(summary = "List topics", description = "Lists the tenant's live (not soft-deleted) topics.")
    @ApiResponse(responseCode = "200", description = "Topics, possibly empty")
    @ApiResponse(responseCode = "404", description = "Unknown tenant", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @GetMapping("/list")
    public ResponseEntity<List<TopicMetadata>> listTopic(@Parameter(description = "Tenant id") @PathVariable String tenantId) {
        List<TopicMetadata> topicMetadataList = topicManagerService.listTopics(tenantId);
        return ResponseEntity.ok(topicMetadataList);
    }

    /**
     * Creates a topic and its partition hypertables.
     *
     * Unset fields of the body are filled with defaults (see {@link TopicRequest#sanitize()}).
     * Returns 200 with a confirmation message. Errors: 400 if the name or settings are invalid, or the
     * name is used by a live topic of this user or by any soft-deleted topic; 404 if the user does not
     * exist; 500 if creating the tables or the metadata fails.
     *
     * @param topicName letters, digits and underscores only
     */
    @Operation(summary = "Create a topic",
            description = "Creates the topic and one TimescaleDB hypertable per partition. Unset fields get their defaults.")
    @ApiResponse(responseCode = "200", description = "Topic created", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "400", description = "Invalid name, settings or JSON body, or the name is already used by a live or soft-deleted topic", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "404", description = "Unknown tenant", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "500", description = "Creating the partition tables or the metadata failed", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @PostMapping("/{topicName}")
    public ResponseEntity<String> createTopic(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name: letters, digits and underscores only") @PathVariable String topicName,
            @RequestBody TopicRequest topicRequest) {
        topicRequest.sanitize();
        topicManagerService.createTopic(topicName,topicRequest,tenantId);
        return ResponseEntity.ok("Topic " + topicName + " created successfully!");

    }

    /**
     * Deletes a topic.
     *
     * By default this is a soft delete that follows the topic's cleanup policy: {@code delete} drops the
     * partition tables and metadata, {@code compact} keeps the data and moves the metadata aside, which
     * reserves the name. With {@code hard=true} the metadata row is removed without being kept; if no live
     * topic exists, the soft-deleted entries for the name are removed and their partition tables dropped.
     * A hard delete of a live {@code compact} topic still only drops the timestamp index, not the tables.
     *
     * Returns 200 with a confirmation message. Errors: 400 for an invalid or reserved name, 404 if the
     * user or topic does not exist, 500 if dropping metadata or tables fails.
     *
     * @param hard skip keeping metadata, and allow removing a soft-deleted topic
     */
    @Operation(summary = "Delete a topic",
            description = """
                    Soft delete by default, following the topic's cleanup policy: `delete` drops the partition tables \
                    and metadata; `compact` keeps the data and moves the metadata aside, which reserves the name. \
                    With `hard=true` the metadata is removed outright, and if no live topic has the name, its \
                    soft-deleted entries and their tables are removed.""")
    @ApiResponse(responseCode = "200", description = "Topic deleted", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "400", description = "Invalid or reserved name", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "500", description = "Dropping metadata or tables failed", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @DeleteMapping("/{topicName}")
    public ResponseEntity<String> deleteTopic(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Remove metadata without keeping it, and allow removing a soft-deleted topic")
            @RequestParam(required = false, defaultValue = "false") Boolean hard) {
        if(hard)
            topicManagerService.hardDeleteTopic(topicName,tenantId);
        else
            topicManagerService.deleteTopic(topicName,tenantId);
        return ResponseEntity.ok("Topic " + topicName + " deleted successfully!");

    }

    /** Maps a missing topic to 404. */
    @ExceptionHandler(TopicNotFoundException.class)
    public ResponseEntity<Object> handleError(TopicNotFoundException ex) {
        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(ex.getMessage());
    }

    /**
     * Maps an unreadable body to 400. An unknown enum value (type, cleanup policy, schema type) surfaces
     * here, wrapped by Jackson; its {@link TopicInvalidException} message is returned as is. Any other
     * parser message names internal classes, so a fixed message is returned instead.
     */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Object> handleError(HttpMessageNotReadableException ex) {
        Throwable cause = ex.getMostSpecificCause();
        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(cause instanceof TopicInvalidException ? cause.getMessage() : "Request body must be a JSON topic definition");
    }

    /** Maps a validation failure to 400. */
    @ExceptionHandler(TopicInvalidException.class)
    public ResponseEntity<Object> handleError(TopicInvalidException ex) {
        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(ex.getMessage());
    }

    /** Maps a failure while changing metadata or partition tables to 500. */
    @ExceptionHandler(TopicGenericException.class)
    public ResponseEntity<Object> handleError(TopicGenericException ex) {
        return ResponseEntity
                .status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ex.getMessage());
    }

    /** Maps a name conflict to 400. */
    @ExceptionHandler(TopicConflictException.class)
    public ResponseEntity<Object> handleError(TopicConflictException ex) {
        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(ex.getMessage());
    }

    /** Maps an unknown tenant to 404. */
    @ExceptionHandler(UserNotFoundException.class)
    public ResponseEntity<Object> handleError(UserNotFoundException ex) {
        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(ex.getMessage());
    }

}