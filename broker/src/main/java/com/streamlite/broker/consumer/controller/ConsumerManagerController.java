package com.streamlite.broker.consumer.controller;

import com.streamlite.broker.openapi.OpenApiConfiguration;
import com.streamlite.broker.consumer.dto.ConsumerResponseDto;
import com.streamlite.broker.consumer.exception.ConsumerConflictException;
import com.streamlite.broker.consumer.exception.ConsumerNotFoundException;
import com.streamlite.broker.consumer.service.ConsumerService;
import com.streamlite.broker.topic.dto.TopicIngestionRequest;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.service.TopicIngestionService;
import com.streamlite.broker.user.exception.UserNotFoundException;
import jakarta.servlet.http.HttpServletRequest;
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
import java.util.Map;
import java.util.Objects;

/**
 * REST endpoints for managing consumer groups on a tenant's topic.
 *
 * These only create, delete and inspect the persisted per-partition offsets; live consumption
 * happens over gRPC in {@link com.streamlite.broker.consumer.service.ConsumerStreamingServiceImpl}.
 */
@RestController
@RequestMapping("/user/{tenantId}/topic/{topicName}/consumer")
@Tag(name = OpenApiConfiguration.TAG_CONSUMERS)
public class ConsumerManagerController {

    private final ConsumerService consumerService;

    public ConsumerManagerController(
            @Autowired
            ConsumerService consumerService) {
        this.consumerService = consumerService;
    }

    /**
     * Creates a consumer group with one offset row per topic partition, all starting at 0.
     *
     * @throws ConsumerConflictException if the group already exists (HTTP 400)
     */
    @Operation(summary = "Create a consumer group",
            description = "Creates the group with a committed offset of 0 on every partition of the topic.")
    @ApiResponse(responseCode = "200", description = "Group created", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "400", description = "The group already exists", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @PostMapping("/{consumerName}")
    public ResponseEntity<String> addConsumer(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Consumer group name") @PathVariable String consumerName) {

        consumerService.add(tenantId, topicName, consumerName);
        return ResponseEntity.ok("Consumer " + consumerName + " created successfully!");
    }

    /** Deletes all of a consumer group's offset rows. Live gRPC sessions of the group are not torn down. */
    @Operation(summary = "Delete a consumer group",
            description = "Deletes the group's committed offsets. Consumers connected over gRPC are not disconnected.")
    @ApiResponse(responseCode = "200", description = "Group deleted", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "404", description = "Unknown tenant, topic or group", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @DeleteMapping("/{consumerName}")
    public ResponseEntity<String> deleteConsumer(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Consumer group name") @PathVariable String consumerName) {

        consumerService.delete(tenantId, topicName, consumerName);
        return ResponseEntity.ok("Consumer " + consumerName + " deleted successfully!");
    }

    /** Returns a consumer group with its committed offset on each partition. */
    @Operation(summary = "Get a consumer group", description = "Returns the group with its committed offset on each partition.")
    @ApiResponse(responseCode = "200", description = "Consumer group")
    @ApiResponse(responseCode = "404", description = "Unknown tenant, topic or group", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @GetMapping("/{consumerName}")
    public ResponseEntity<ConsumerResponseDto> getConsumer(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Consumer group name") @PathVariable String consumerName) {

        ConsumerResponseDto consumerResponseDto = consumerService.get(tenantId, topicName, consumerName);
        return ResponseEntity.ok(consumerResponseDto);
    }

    /** Returns every consumer group on the topic with its committed offsets; empty if there are none. */
    @Operation(summary = "List consumer groups", description = "Returns every consumer group on the topic with its committed offsets.")
    @ApiResponse(responseCode = "200", description = "Consumer groups, possibly empty")
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "text/plain", schema = @Schema(type = "string")))
    @GetMapping("/list")
    public ResponseEntity<List<ConsumerResponseDto>> listConsumers(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName) {

        List<ConsumerResponseDto> consumerResponseDtoList = consumerService.list(tenantId, topicName);
        return ResponseEntity.ok(consumerResponseDtoList);
    }

    /** Maps an unknown topic to HTTP 404. */
    @ExceptionHandler(TopicNotFoundException.class)
    public ResponseEntity<Object> handleError(TopicNotFoundException ex) {
        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(ex.getMessage());
    }

    /** Maps an unknown tenant to HTTP 404. */
    @ExceptionHandler(UserNotFoundException.class)
    public ResponseEntity<Object> handleError(UserNotFoundException ex) {
        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(ex.getMessage());
    }

    /** Maps a duplicate consumer group to HTTP 400. */
    @ExceptionHandler(ConsumerConflictException.class)
    public ResponseEntity<Object> handleError(ConsumerConflictException ex) {
        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(ex.getMessage());
    }

    /** Maps an unknown consumer group to HTTP 404. */
    @ExceptionHandler(ConsumerNotFoundException.class)
    public ResponseEntity<Object> handleError(ConsumerNotFoundException ex) {
        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(ex.getMessage());
    }

}