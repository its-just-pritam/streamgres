package com.streamlite.broker.platform;

import com.streamlite.broker.consumer.exception.ConsumerConflictException;
import com.streamlite.broker.consumer.exception.ConsumerNotFoundException;
import com.streamlite.broker.openapi.ErrorResponse;
import com.streamlite.broker.openapi.OpenApiConfiguration;
import com.streamlite.broker.platform.dto.PlatformDtos.*;
import com.streamlite.broker.topic.exception.TopicInvalidException;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.user.exception.UserNotFoundException;
import io.swagger.v3.oas.annotations.Operation;
import lombok.extern.slf4j.Slf4j;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.Map;

/**
 * API used by the Streamgres web UI. Everything here reads state, except offset resets
 * and the live (browser) consumer.
 *
 * Every endpoint here needs a console session for the tenant in the path
 * ({@link com.streamlite.broker.auth.SessionAuthInterceptor}): 401 without one, 403 for another tenant.
 * Errors are returned as {@code {"error": message}}: 404 for an unknown tenant, topic or
 * consumer group, 409 for a conflicting offset reset, 400 for invalid input.
 */
@Slf4j
@RestController
public class PlatformController {

    private final PlatformService platformService;
    private final LiveConsumerService liveConsumerService;
    private final PerformanceService performanceService;

    public PlatformController(PlatformService platformService, LiveConsumerService liveConsumerService,
                              PerformanceService performanceService) {
        this.platformService = platformService;
        this.liveConsumerService = liveConsumerService;
        this.performanceService = performanceService;
    }

    /** Lists every registered tenant id, sorted. */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "List tenants", description = "Every registered tenant id, sorted.")
    @GetMapping("/tenants")
    public List<String> tenants() {
        return platformService.tenants();
    }

    /**
     * Tenant dashboard: per-topic summaries (counts, lag, live members) and their totals.
     * Partition sizes are not computed here. 404 if the tenant does not exist.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Tenant overview",
            description = "Per-topic summaries (message counts, lag, live members) and their totals. Partition sizes are not included.")
    @ApiResponse(responseCode = "200", description = "Overview")
    @ApiResponse(responseCode = "404", description = "Unknown tenant", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/user/{tenantId}/overview")
    public Overview overview(@Parameter(description = "Tenant id") @PathVariable String tenantId) {
        return platformService.overview(tenantId);
    }

    /**
     * The tenant's throughput, latency, lag and refused calls over a time range, read from Prometheus.
     * The ADMIN tenant also gets whole-broker health. Answers {@code available = false} when Prometheus is
     * not configured or does not answer. {@code topic} narrows the series to one topic. 400 for an unknown
     * range, 404 for an unknown tenant or topic.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Performance",
            description = "Throughput, latency percentiles, consumer lag and refused calls for the tenant, from Prometheus. "
                    + "The ADMIN tenant also gets whole-broker health. `available = false` when Prometheus is not configured or not answering.")
    @ApiResponse(responseCode = "200", description = "Performance series")
    @ApiResponse(responseCode = "400", description = "Unknown range", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @ApiResponse(responseCode = "404", description = "Unknown tenant", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/user/{tenantId}/performance")
    public Performance performance(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Time range: 15m, 1h, 6h or 24h", schema = @Schema(defaultValue = "1h", allowableValues = {"15m", "1h", "6h", "24h"}))
            @RequestParam(defaultValue = "1h") String range,
            @Parameter(description = "Only this topic; omit for all of the tenant's topics") @RequestParam(required = false) String topic) {
        var user = platformService.user(tenantId);
        if (topic != null && !topic.isBlank())
            platformService.topic(user, topic);   // 404 for a topic the tenant does not own
        return performanceService.performance(tenantId, range, topic);
    }

    /**
     * Partition assignments the broker currently holds in memory for the tenant, including
     * stale ones (flagged {@code live = false}). 404 if the tenant does not exist.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Consumer sessions",
            description = "Partition assignments the broker holds in memory for the tenant, including stale ones (`live = false`).")
    @ApiResponse(responseCode = "200", description = "Sessions, possibly empty")
    @ApiResponse(responseCode = "404", description = "Unknown tenant", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/user/{tenantId}/sessions")
    public List<LiveSession> sessions(@Parameter(description = "Tenant id") @PathVariable String tenantId) {
        platformService.user(tenantId);
        return platformService.sessions(tenantId);
    }

    /**
     * Topic detail: summary plus per-partition offset range, latest timestamp and on-disk size.
     * 404 if the tenant or topic does not exist.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Topic statistics",
            description = "Topic summary plus per-partition offset range, latest timestamp and on-disk size.")
    @ApiResponse(responseCode = "200", description = "Topic statistics")
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/user/{tenantId}/topic/{topicName}/stats")
    public TopicStats topicStats(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName) {
        return platformService.topicStats(tenantId, topicName);
    }

    /**
     * Partition a message with {@code key} is routed to, using the same hash as ingestion.
     * 404 if the tenant or topic does not exist.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Partition for a key", description = "The partition a message with this key is routed to, using the same hash as ingestion.")
    @ApiResponse(responseCode = "200", description = "Partition")
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/user/{tenantId}/topic/{topicName}/partition-for")
    public PartitionForKey partitionForKey(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Message key") @RequestParam String key) {
        return platformService.partitionForKey(tenantId, topicName, key);
    }

    /**
     * Browses stored messages without affecting any consumer offset; see
     * {@link PlatformService#browse}. {@code limit} is clamped to 1..500.
     * 400 if {@code partition} is out of range, 404 if the tenant or topic does not exist.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Browse messages",
            description = """
                    Reads stored messages without moving any consumer offset. With `partition`, returns that partition \
                    in ascending offset order: from `from` onwards if set, otherwise its newest `limit` messages. \
                    Without `partition`, returns the newest messages across all partitions, newest first.""")
    @ApiResponse(responseCode = "200", description = "A page of messages")
    @ApiResponse(responseCode = "400", description = "Partition out of range", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/user/{tenantId}/topic/{topicName}/messages")
    public MessagePage messages(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Partition to read; omit to read across all partitions")
            @RequestParam(required = false) Integer partition,
            @Parameter(description = "Return messages at or after this offset; ignored without `partition`")
            @RequestParam(required = false) Long from,
            @Parameter(description = "Maximum number of messages, clamped to 1..500", schema = @Schema(defaultValue = "50", minimum = "1", maximum = "500"))
            @RequestParam(defaultValue = "50") int limit) {
        return platformService.browse(tenantId, topicName, partition, from, limit);
    }

    /**
     * Status, members and per-partition lag of every consumer group on the topic.
     * 404 if the tenant or topic does not exist.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Consumer groups of a topic", description = "Status, members and per-partition lag of every consumer group on the topic.")
    @ApiResponse(responseCode = "200", description = "Groups, possibly empty")
    @ApiResponse(responseCode = "404", description = "Unknown tenant or topic", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/user/{tenantId}/topic/{topicName}/groups")
    public List<GroupStatus> groups(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName) {
        return platformService.groups(tenantId, topicName);
    }

    /**
     * Status and per-partition lag of one consumer group.
     * 404 if the tenant, topic or group does not exist.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Consumer group lag", description = "Status and per-partition lag of one consumer group.")
    @ApiResponse(responseCode = "200", description = "Group status")
    @ApiResponse(responseCode = "404", description = "Unknown tenant, topic or group", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/user/{tenantId}/topic/{topicName}/consumer/{consumerName}/lag")
    public GroupStatus lag(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Consumer group name") @PathVariable String consumerName) {
        return platformService.group(tenantId, topicName, consumerName);
    }

    /**
     * Moves the group's committed offsets and returns its new status; see
     * {@link PlatformService#resetOffsets}. 409 if the group has live members, 400 for an
     * invalid position or offset, 404 if the tenant, topic, group or partition does not exist.
     */
    @Operation(tags = OpenApiConfiguration.TAG_PLATFORM, summary = "Reset committed offsets",
            description = """
                    Moves the group's committed offsets to `earliest`, `latest` or a given `offset`, for one partition \
                    or all of them, and returns the group's new status. Only allowed while the group has no live members.""")
    @io.swagger.v3.oas.annotations.parameters.RequestBody(required = true,
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = OffsetResetRequest.class),
                    examples = {
                            @ExampleObject(name = "replay", summary = "Replay everything on all partitions", value = "{\"position\": \"earliest\"}"),
                            @ExampleObject(name = "seek", summary = "Seek partition 0 to offset 100", value = "{\"partition\": 0, \"position\": \"offset\", \"offset\": 100}")
                    }))
    @ApiResponse(responseCode = "200", description = "Offsets moved; the group's new status")
    @ApiResponse(responseCode = "400", description = "Invalid position or offset", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @ApiResponse(responseCode = "404", description = "Unknown tenant, topic, group or partition", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @ApiResponse(responseCode = "409", description = "The group has live members", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @PostMapping("/user/{tenantId}/topic/{topicName}/consumer/{consumerName}/offsets")
    public GroupStatus resetOffsets(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Consumer group name") @PathVariable String consumerName,
            @RequestBody OffsetResetRequest request) {
        return platformService.resetOffsets(tenantId, topicName, consumerName, request);
    }

    /**
     * Joins the consumer group from the browser and streams it as Server-Sent Events; see
     * {@link LiveConsumerService}. Events: {@code status} (JOINING, CONSUMING, REBALANCING,
     * IDLE, LEFT), {@code assignment} (partitions and their sessions), {@code message} and
     * {@code error}; idle polls send a {@code ping} comment.
     *
     * The group must already exist (404 otherwise, before the stream opens). Reusing an
     * {@code instanceId} replaces that instance's previous stream; when omitted a random
     * {@code ui-xxxxxxxx} id is generated. {@code pollMs} is at least 250 and
     * {@code timeoutSeconds} (the session heartbeat timeout) at least 30.
     */
    @Operation(summary = "Consume live (Server-Sent Events)", tags = OpenApiConfiguration.TAG_LIVE,
            description = """
                    Joins the consumer group from the browser and streams it as Server-Sent Events. The instance takes \
                    part in rebalancing like a gRPC consumer.

                    Events:
                    - `status`: `JOINING`, `CONSUMING`, `REBALANCING`, `IDLE` or `LEFT`
                    - `assignment`: the partitions held and their session ids (needed for manual acks)
                    - `message`: a consumed message
                    - `error`: a failure; the stream ends
                    - a `ping` comment while idle

                    Reusing an `instanceId` replaces that instance's previous stream.""")
    @ApiResponse(responseCode = "200", description = "Event stream", content = @Content(mediaType = "text/event-stream", schema = @Schema(type = "string")))
    @ApiResponse(responseCode = "404", description = "Unknown tenant, topic or group (returned before the stream opens)", content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping(value = "/user/{tenantId}/topic/{topicName}/consumer/{consumerName}/live", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter live(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Topic name") @PathVariable String topicName,
            @Parameter(description = "Consumer group name") @PathVariable String consumerName,
            @Parameter(description = "Consumer instance id; a random `ui-xxxxxxxx` id when omitted")
            @RequestParam(required = false) String instanceId,
            @Parameter(description = "Commit each batch as soon as it is sent; with `false`, acknowledge via `POST /user/{tenantId}/live/ack`")
            @RequestParam(defaultValue = "true") boolean autoAck,
            @Parameter(description = "Poll interval in milliseconds, at least 250", schema = @Schema(defaultValue = "1000", minimum = "250"))
            @RequestParam(defaultValue = "1000") long pollMs,
            @Parameter(description = "Session heartbeat timeout in seconds, at least 30", schema = @Schema(defaultValue = "60", minimum = "30"))
            @RequestParam(defaultValue = "60") long timeoutSeconds) {
        // Fail fast with a normal HTTP error if the group does not exist
        platformService.group(tenantId, topicName, consumerName);
        return liveConsumerService.open(tenantId, topicName, consumerName, instanceId, autoAck, pollMs, timeoutSeconds);
    }

    /**
     * Commits an offset for a live consumer running with {@code autoAck=false}.
     * Returns {@code {"connected": false}} if the session is gone or no longer owns that
     * partition, signalling the UI that a rebalance happened. A session of another tenant is
     * treated as gone.
     */
    @Operation(summary = "Acknowledge a live message", tags = OpenApiConfiguration.TAG_LIVE,
            description = """
                    Commits an offset for a live consumer opened with `autoAck=false`. `connected: false` means the \
                    session is gone or no longer owns the partition, i.e. a rebalance happened.""")
    @ApiResponse(responseCode = "200", description = "Whether the session still owns the partition",
            content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"connected\": true}")))
    @PostMapping("/user/{tenantId}/live/ack")
    public Map<String, Object> liveAck(@Parameter(description = "Tenant id") @PathVariable String tenantId, @RequestBody LiveAckRequest request) {
        boolean connected = liveConsumerService.ack(tenantId, request.session(), request.partition(), request.offset());
        return Map.of("connected", connected);
    }

    /**
     * Stops a live consumer stream and leaves the group. Returns {@code {"stopped": false}} if no
     * stream with that instance id is open on this broker. The {@code tenantId} is not checked.
     */
    @Operation(summary = "Stop a live consumer", tags = OpenApiConfiguration.TAG_LIVE,
            description = "Closes the instance's event stream and leaves the group. `stopped: false` if no such stream is open on this broker.")
    @ApiResponse(responseCode = "200", description = "Whether a stream was stopped",
            content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"stopped\": true}")))
    @PostMapping("/user/{tenantId}/live/{instanceId}/stop")
    public Map<String, Object> liveStop(
            @Parameter(description = "Tenant id") @PathVariable String tenantId,
            @Parameter(description = "Consumer instance id") @PathVariable String instanceId) {
        return Map.of("stopped", liveConsumerService.stop(instanceId));
    }

    // ---------------------------------------------------------------- errors

    /** Maps unknown tenant, topic or consumer group to 404. */
    @ExceptionHandler({UserNotFoundException.class, TopicNotFoundException.class, ConsumerNotFoundException.class})
    public ResponseEntity<Map<String, String>> notFound(RuntimeException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", e.getMessage()));
    }

    /** Maps conflicts (offset reset while the group has live members) to 409. */
    @ExceptionHandler(ConsumerConflictException.class)
    public ResponseEntity<Map<String, String>> conflict(RuntimeException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", e.getMessage()));
    }

    /** Maps invalid topic names, partitions, positions or offsets to 400. */
    @ExceptionHandler(TopicInvalidException.class)
    public ResponseEntity<Map<String, String>> badRequest(TopicInvalidException e) {
        return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
    }

    /**
     * Maps other invalid arguments to 400. These come from libraries, not from the broker's own checks,
     * so their message is only logged.
     */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> badArgument(IllegalArgumentException e) {
        log.warn("Rejected console request: {}", e.toString());
        return ResponseEntity.badRequest().body(Map.of("error", "Invalid request"));
    }
}
