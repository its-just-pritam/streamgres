package com.streamlite.broker.consumer.service;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import com.google.rpc.Status;
import com.streamlite.broker.auth.GrpcAuth;
import com.streamlite.broker.consumer.dto.ConsumerState;
import com.streamlite.broker.consumer.dto.session.LiveConsumerGroup;
import com.streamlite.broker.consumer.dto.session.LivePartition;
import com.streamlite.broker.consumer.dto.session.LiveTopic;
import com.streamlite.broker.consumer.dto.session.LiveListener;
import com.streamlite.broker.consumer.exception.ConsumerNotFoundException;
import com.streamlite.broker.consumer.model.ConsumerMetadata;
import com.streamlite.broker.grpc.*;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.user.exception.UserNotFoundException;
import com.streamlite.broker.platform.PerformanceMetrics;
import io.micrometer.core.instrument.Timer;
import io.grpc.StatusRuntimeException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.server.advice.GrpcAdvice;
import net.devh.boot.grpc.server.advice.GrpcExceptionHandler;
import net.devh.boot.grpc.server.service.GrpcService;
import org.springframework.beans.factory.annotation.Autowired;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.stream.Collectors;

import static com.streamlite.broker.consumer.ConsumerConnections.*;

/**
 * gRPC consumer streaming service: consumer group membership, partition assignment and message delivery.
 *
 * Clients {@code join} a group to get one session per assigned partition, then use that session to
 * {@code listen} for messages (each heartbeat also keeps the session alive) and {@code ack} offsets; {@code pulse}
 * keeps a session alive without fetching, for clients that process a batch for a long time. Assignments live only
 * in {@link com.streamlite.broker.consumer.ConsumerConnections}; committed offsets are persisted through
 * {@link ConsumerService}. Delivery is at-least-once: messages are re-sent until acknowledged.
 *
 * Calls authenticate with the tenant's client secret as {@code x-client-secret} metadata. {@code join},
 * {@code refresh} and {@code leave} must name that tenant; {@code listen}, {@code ack} and {@code pulse}
 * treat another tenant's session as unknown. See {@link GrpcAuth} for the transition mode.
 */
@Slf4j
@GrpcService
public class ConsumerStreamingServiceImpl extends ConsumerStreamingServiceGrpc.ConsumerStreamingServiceImplBase {

    @Autowired
    private ConsumerService consumerService;

    @Autowired
    private MeterRegistry meterRegistry;

    /** Binds calls to the tenant of their client secret (see {@link com.streamlite.broker.auth.GrpcClientAuthInterceptor}). */
    @Autowired
    private GrpcAuth grpcAuth;

    /**
     * Adds an instance to a consumer group and rebalances all of the group's partitions across its instances.
     *
     * The request's {@code batch_size} (1 to 100, 0 for the default of 10) caps how many messages each
     * {@code listen} heartbeat returns for this instance's sessions; any other value is refused with
     * {@code INVALID_ARGUMENT} before the group is touched.
     *
     * Every existing session is invalidated, so other instances learn of the rebalance through a
     * {@code NOT_FOUND} from listen or a failed ack or pulse, and must {@code refresh}. Streams one assignment per partition given to the calling
     * instance (possibly none), then completes. If the group is already rebalancing, streams a single
     * message with status {@code REBALANCING} and no partition, and the client should retry.
     */
    @Override
    public void join(RpcConsumerMetadata request, StreamObserver<PartitionAssignmentMetadata> responseObserver) {

        grpcAuth.requireTenant(request.getUser());
        if (request.getBatchSize() < 0 || request.getBatchSize() > LivePartition.MAX_BATCH_SIZE)
            throw io.grpc.Status.INVALID_ARGUMENT
                    .withDescription("batch_size must be between 1 and " + LivePartition.MAX_BATCH_SIZE + ", or 0 for the default of " + LivePartition.DEFAULT_BATCH_SIZE)
                    .asRuntimeException();
        List<ConsumerMetadata> consumerMetadataList = consumerService.validateListener(request.getUser(), request.getTopic(), request.getConsumerGroup());
        PerformanceMetrics.prepare(meterRegistry, request.getUser(), request.getTopic());
        log.info("Consumer instance joining → group={}, instance={}, topic={}",
                request.getConsumerGroup(), request.getInstanceId(), request.getTopic());

        // Return if the consumer is already re-balancing
        String consumerStatusKey = request.getUser() + ";" + request.getTopic() + ";" + request.getConsumerGroup();
        if(consumerStateMap.computeIfAbsent(consumerStatusKey, t -> ConsumerState.IDLE) == ConsumerState.REBALANCING) {
            responseObserver.onNext(PartitionAssignmentMetadata.newBuilder()
                    .setTopic(request.getTopic())
                    .setConsumerGroup(request.getConsumerGroup())
                    .setConsumerStatus(ConsumerState.REBALANCING.name())
                    .build());
            responseObserver.onCompleted();
            return;
        } else consumerStateMap.put(consumerStatusKey, ConsumerState.REBALANCING);

        LiveListener liveListener = activeListeners.computeIfAbsent(request.getUser(), au -> new LiveListener());
        LiveTopic liveTopic = liveListener.getTopics().computeIfAbsent(request.getTopic(), t -> new LiveTopic());
        LiveConsumerGroup liveConsumerGroup = liveTopic.getConsumerGroups().computeIfAbsent(request.getConsumerGroup(), cg -> new LiveConsumerGroup());

        // Time to re-balance existing live partition assignments after the addition of a new instance
        Map<Integer, LivePartition> newLivePartitions = balancePartitions(request, liveConsumerGroup, consumerMetadataList, OffsetDateTime.now());
        liveConsumerGroup.setPartitions(newLivePartitions);

        Set<PartitionAssignmentMetadata> partitionAssignments = newLivePartitions.values().stream()
                .filter(livePartition -> Objects.equals(livePartition.getInstanceId(), request.getInstanceId()))
                .map(livePartition -> PartitionAssignmentMetadata.newBuilder()
                        .setTopic(request.getTopic())
                        .setConsumerGroup(request.getConsumerGroup())
                        .setConsumerId(request.getConsumerGroup() + "-" + livePartition.getPartition())
                        .setPartition(livePartition.getPartition())
                        .setSession(livePartition.getSession())
                        .setConsumerStatus(ConsumerState.ACTIVE.name())
                        .build())
                .collect(Collectors.toSet());


        // Push partition assignment to a client
        for(PartitionAssignmentMetadata partitionAssignmentMetadata: partitionAssignments) {
            responseObserver.onNext(partitionAssignmentMetadata);
            log.info("Assigned partition={} with session={}", partitionAssignmentMetadata.getPartition(), partitionAssignmentMetadata.getSession());
        }

        responseObserver.onCompleted();
        consumerStateMap.put(consumerStatusKey, ConsumerState.ACTIVE);
    }

    /**
     * Returns the calling instance's current partition assignments without rebalancing.
     *
     * Used by instances whose sessions were invalidated by another instance's join. If the group is not
     * {@code ACTIVE}, streams a single message carrying the group's status and no partition.
     */
    @Override
    public void refresh(RpcConsumerMetadata request, StreamObserver<PartitionAssignmentMetadata> responseObserver) {

        grpcAuth.requireTenant(request.getUser());
        consumerService.validateListener(request.getUser(), request.getTopic(), request.getConsumerGroup());
        log.info("Consumer instance refreshing → group={}, instance={}, topic={}",
                request.getConsumerGroup(), request.getInstanceId(), request.getTopic());

        // Return if the consumer is already re-balancing
        String consumerStatusKey = request.getUser() + ";" + request.getTopic() + ";" + request.getConsumerGroup();
        if(consumerStateMap.computeIfAbsent(consumerStatusKey, t -> ConsumerState.IDLE) != ConsumerState.ACTIVE) {
            responseObserver.onNext(PartitionAssignmentMetadata.newBuilder()
                    .setTopic(request.getTopic())
                    .setConsumerGroup(request.getConsumerGroup())
                    .setConsumerStatus(consumerStateMap.get(consumerStatusKey).name())
                    .build());
            responseObserver.onCompleted();
            return;
        }

        LiveListener liveListener = activeListeners.computeIfAbsent(request.getUser(), au -> new LiveListener());
        LiveTopic liveTopic = liveListener.getTopics().computeIfAbsent(request.getTopic(), t -> new LiveTopic());
        LiveConsumerGroup liveConsumerGroup = liveTopic.getConsumerGroups().computeIfAbsent(request.getConsumerGroup(), cg -> new LiveConsumerGroup());

        Set<PartitionAssignmentMetadata> partitionAssignments = liveConsumerGroup.getPartitions().values()
                .stream()
                .filter(livePartition -> Objects.equals(livePartition.getInstanceId(), request.getInstanceId()))
                .map(livePartition -> PartitionAssignmentMetadata.newBuilder()
                        .setTopic(request.getTopic())
                        .setConsumerGroup(request.getConsumerGroup())
                        .setConsumerId(request.getConsumerGroup() + "-" + livePartition.getPartition())
                        .setPartition(livePartition.getPartition())
                        .setSession(livePartition.getSession())
                        .setConsumerStatus(ConsumerState.ACTIVE.name())
                        .build())
                .collect(Collectors.toSet());


        // Push partition assignment to a client
        for(PartitionAssignmentMetadata partitionAssignmentMetadata: partitionAssignments) {
            responseObserver.onNext(partitionAssignmentMetadata);
            log.info("Discovered partition={} with session={}", partitionAssignmentMetadata.getPartition(), partitionAssignmentMetadata.getSession());
        }

        responseObserver.onCompleted();
        consumerStateMap.put(consumerStatusKey, ConsumerState.ACTIVE);
    }


    /**
     * Computes a fresh partition-to-instance assignment for a consumer group, including the joining instance.
     *
     * Partitions are spread round-robin by {@code partitionId % instanceCount}, over the instances sorted by id. Instances keep their
     * session ids where possible: a session is reused only if its heartbeat has not timed out, otherwise
     * a new UUID is issued. Instances whose sessions are all timed out are dropped and receive no partitions. Each
     * assignment's timeout is the instance's largest known timeout, with a floor of 300 seconds. Each instance keeps
     * the batch size it joined with; the joining instance uses the one it sent (0 becomes the default).
     *
     * Side effect: removes all the group's old sessions from {@code activeSessions} and registers the
     * new ones.
     *
     * @param now time used to judge session expiry and stamped as every assignment's {@code lastUpdated}
     * @return partition id to its new assignment
     */
    static Map<Integer, LivePartition> balancePartitions(
            RpcConsumerMetadata request,
            LiveConsumerGroup liveConsumerGroup,
            List<ConsumerMetadata> consumerMetadataList,
            OffsetDateTime now) {

        Collection<LivePartition> oldLivePartitions = liveConsumerGroup.getPartitions().values();

        // Unexpired sessions, per instance, to be reused. An instance with none is dead and gets no partitions;
        // the joining instance is always included.
        Map<String, Deque<String>> reusableSessions = new HashMap<>();
        for (LivePartition old : oldLivePartitions)
            if (!old.isExpired(now))
                reusableSessions.computeIfAbsent(old.getInstanceId(), i -> new ArrayDeque<>()).add(old.getSession());
        reusableSessions.computeIfAbsent(request.getInstanceId(), i -> new ArrayDeque<>());

        // Largest known timeout per instance; the joining instance uses the one it sent
        Map<String, Long> timeouts = new HashMap<>();
        for (LivePartition old : oldLivePartitions)
            timeouts.merge(old.getInstanceId(), old.getTimeout(), Math::max);
        timeouts.put(request.getInstanceId(), request.getTimeout());

        // Batch size per instance: what it joined with; the joining instance uses the one it sent
        Map<String, Integer> batchSizes = new HashMap<>();
        for (LivePartition old : oldLivePartitions) {
            batchSizes.put(old.getInstanceId(), old.batchSizeOrDefault());
        }
        batchSizes.put(request.getInstanceId(),
                request.getBatchSize() > 0 ? request.getBatchSize() : LivePartition.DEFAULT_BATCH_SIZE);

        oldLivePartitions.forEach(old -> activeSessions.remove(old.getSession()));

        // Round-robin by partition id over the live instances
        List<String> instances = reusableSessions.keySet().stream().sorted().toList();
        Map<Integer, LivePartition> assignment = new HashMap<>();
        for (ConsumerMetadata consumerMetadata : consumerMetadataList) {
            String instance = instances.get(consumerMetadata.getPartitionId() % instances.size());
            String session = reusableSessions.get(instance).poll();
            if (session == null)
                session = UUID.randomUUID().toString();

            LivePartition livePartition = new LivePartition();
            livePartition.setUser(request.getUser());
            livePartition.setTopic(request.getTopic());
            livePartition.setConsumer(request.getConsumerGroup());
            livePartition.setPartition(consumerMetadata.getPartitionId());
            livePartition.setOffset(consumerMetadata.getPartitionOffset());
            livePartition.setInstanceId(instance);
            livePartition.setSession(session);
            livePartition.setTimeout(Math.max(LivePartition.DEFAULT_TIMEOUT_SECONDS, timeouts.get(instance)));
            livePartition.setBatchSize(batchSizes.get(instance));
            livePartition.setLastUpdated(now);

            activeSessions.put(session, livePartition);
            assignment.put(livePartition.getPartition(), livePartition);
        }
        return assignment;
    }


    /**
     * Streams messages for a session in response to heartbeats.
     *
     * Each heartbeat counts as a pulse: it refreshes the session's last-updated time, then triggers one read
     * of up to the session's batch size (set on join, 10 by default) messages after the partition's committed offset, which are pushed to the client. Since
     * reading does not advance the offset, unacknowledged messages are delivered again on the next heartbeat.
     *
     * A heartbeat for a session that is unknown, expired, reassigned by a rebalance, or owned by another
     * tenant ends the stream with {@code NOT_FOUND}; all four get the same status so other tenants'
     * sessions are not revealed. A failure while reading (for example the topic was deleted) ends the
     * stream with the status {@link GlobalGrpcExceptionHandler} maps it to. Use one stream per session:
     * ending the stream also ends it for any other session heartbeating on it.
     */
    @Override
    public StreamObserver<Heartbeat> listen(StreamObserver<StreamgresMessage> responseObserver) {

        return new StreamObserver<>() {

            /** Set once the response stream is closed, so later heartbeats are dropped instead of written to it. */
            private boolean closed;

            @Override
            public void onNext(Heartbeat request) {
                if (closed) return;

                LivePartition livePartition = liveSession(request.getSession());
                if (livePartition == null || !grpcAuth.mayUseSession(livePartition.getUser())) {
                    PerformanceMetrics.refused(meterRegistry, callerTenant(livePartition), null, PerformanceMetrics.LISTEN_UNKNOWN_SESSION);
                    fail(io.grpc.Status.NOT_FOUND
                            .withDescription("Unknown or expired session; refresh or join again")
                            .asRuntimeException());
                    return;
                }
                livePartition.setLastUpdated(OffsetDateTime.now());

                List<StreamgresMessage> streamgresMessageList;
                Timer.Sample read = Timer.start(meterRegistry);
                try {
                    streamgresMessageList = consumerService
                            .fetchMessages(livePartition.getUser(), livePartition.getTopic(), livePartition.getConsumer(),
                                    livePartition.getPartition(), livePartition.batchSizeOrDefault())
                            .stream()
                            .map(partitionMessageDto -> StreamgresMessage.newBuilder()
                                    .setMessage(ByteString.copyFrom(partitionMessageDto.getMsgValue(), StandardCharsets.UTF_8))
                                    .setKey(Optional.ofNullable(partitionMessageDto.getMsgKey()).orElse(""))
                                    .setOffset(partitionMessageDto.getOffset())
                                    .setPartition(livePartition.getPartition())
                                    .setTimestamp(Timestamp.newBuilder()
                                            .setSeconds(partitionMessageDto.getTimestamp().toInstant().getEpochSecond())
                                            .setNanos(partitionMessageDto.getTimestamp().getNano())
                                            .build())
                                    .build())
                            .toList();
                    read.stop(PerformanceMetrics.readTimer(meterRegistry, livePartition.getUser(), livePartition.getTopic()));
                } catch (RuntimeException e) {
                    PerformanceMetrics.refused(meterRegistry, livePartition.getUser(), livePartition.getTopic(), PerformanceMetrics.READ_FAILED);
                    log.warn("listen() read failed for session={}: {}", request.getSession(), e.getMessage());
                    fail(toStatus(e));
                    return;
                }

                streamgresMessageList.forEach(responseObserver::onNext);
                if (!streamgresMessageList.isEmpty())
                    Counter.builder("streamgres.messages.delivered")
                            .description("Messages sent to consumers")
                            .tag("user", livePartition.getUser())
                            .tag("topic", livePartition.getTopic())
                            .tag("consumer_group", livePartition.getConsumer())
                            .register(meterRegistry)
                            .increment(streamgresMessageList.size());
            }

            @Override
            public void onError(Throwable throwable) {
                // The client cancelled or broke the stream: the call is already closed, so there is nothing to answer
                log.debug("listen() stream closed by client: {}", throwable.getMessage());
                closed = true;
            }

            @Override
            public void onCompleted() {
                if (closed) return;
                closed = true;
                responseObserver.onCompleted();
            }

            private void fail(Throwable status) {
                closed = true;
                responseObserver.onError(status);
            }
        };
    }

    /** The gRPC status a read failure inside a stream is reported with, matching {@link GlobalGrpcExceptionHandler}. */
    /**
     * Tenant to charge a refused call to: the caller's, from its client secret; else the session owner's
     * (gRPC auth turned off); else {@code null}, counted as unknown.
     */
    private static String callerTenant(LivePartition livePartition) {
        String caller = GrpcAuth.TENANT.get();
        if (caller != null) return caller;
        return livePartition != null ? livePartition.getUser() : null;
    }

    static StatusRuntimeException toStatus(RuntimeException e) {
        if (e instanceof StatusRuntimeException sre) return sre;
        if (e instanceof GrpcAuth.Denied denied) return denied.status().asRuntimeException();
        if (e instanceof UserNotFoundException || e instanceof TopicNotFoundException || e instanceof ConsumerNotFoundException)
            return io.grpc.Status.NOT_FOUND.withDescription(e.getMessage()).asRuntimeException();
        return io.grpc.Status.INTERNAL.withDescription("Could not read messages").asRuntimeException();
    }

    /**
     * Receives offset acknowledgements and replies with whether the session is still valid.
     *
     * If the session is gone, replies {@code connected=false}. If the ack's partition matches the session's
     * assignment, commits the offset (never moving backwards), refreshes the heartbeat and replies
     * {@code connected=true}. If it names a different partition, flushes the offset to that partition only
     * if this session still owns it, and replies {@code connected=false} to prompt a refresh.
     *
     * Note that the response stream is completed after the first acknowledgement.
     */
    @Override
    public StreamObserver<Acknowledgement> ack(StreamObserver<HealthStatus> responseObserver) {
        return new StreamObserver<>() {

            @Override
            public void onNext(Acknowledgement request) {
                String session = request.getSession();
                LivePartition livePartition = liveSession(session);
                boolean isAlive = livePartition != null && grpcAuth.mayUseSession(livePartition.getUser());
                log.info("Acknowledgement from session={} → {}", session, isAlive ? "CONNECTED" : "DISCONNECTED");

                if(!isAlive) {
                    PerformanceMetrics.refused(meterRegistry, callerTenant(livePartition), null, PerformanceMetrics.ACK_REFUSED);
                    responseObserver.onNext(HealthStatus.newBuilder()
                            .setConnected(false)
                            .build());
                    responseObserver.onCompleted();
                    return;
                }

                OffsetDateTime now = OffsetDateTime.now();

                // Check if the partition assignment is in sync with the database
                // If not, update the offset anyway, but send negative pulse to prompt refresh
                if(livePartition.getPartition() == request.getPartition()) {
                    livePartition.setLastUpdated(now);
                    livePartition.setOffset(Math.max(livePartition.getOffset(), request.getOffset()));
                    consumerService.updatePartitionOffset(livePartition.getUser(), livePartition.getTopic(), livePartition.getConsumer(), livePartition.getPartition(), livePartition.getOffset(), now, session);

                    responseObserver.onNext(HealthStatus.newBuilder()
                            .setConnected(true)
                            .build());
                    responseObserver.onCompleted();
                } else {
                    consumerService.verifyAndUpdatePartition(livePartition.getUser(), livePartition.getTopic(), livePartition.getConsumer(), request.getPartition(), livePartition.getOffset(), now, session);
                    PerformanceMetrics.refused(meterRegistry, livePartition.getUser(), livePartition.getTopic(), PerformanceMetrics.ACK_REFUSED);
                    responseObserver.onNext(HealthStatus.newBuilder()
                            .setConnected(false)
                            .build());
                    responseObserver.onCompleted();
                }
            }

            @Override
            public void onError(Throwable throwable) {
                log.error("ack() stream encountered error: {}", throwable.getMessage(), throwable);
                responseObserver.onError(throwable);
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
            }
        };
    }

    /**
     * Keeps a session alive without fetching, by refreshing its last-updated time, and replies whether the
     * session still exists. Clients that call {@code listen} regularly do not need it: each listen heartbeat
     * does the same. It is for clients whose processing of a batch may approach the timeout, and for a
     * cheap liveness check. A pulse that arrives after the session's timeout is answered {@code connected=false}:
     * it does not revive the session, and the client must {@code refresh} or {@code join}.
     */
    @Override
    public void pulse(Heartbeat request, StreamObserver<HealthStatus> responseObserver) {

        String session = request.getSession();
        LivePartition livePartition = liveSession(session);
        boolean isAlive = livePartition != null && grpcAuth.mayUseSession(livePartition.getUser());
        log.info("Heartbeat from session={} → {}", session, isAlive ? "CONNECTED" : "DISCONNECTED");

        if(isAlive)
            livePartition.setLastUpdated(OffsetDateTime.now());
        else
            PerformanceMetrics.refused(meterRegistry, callerTenant(livePartition), null, PerformanceMetrics.PULSE_REFUSED);

        HealthStatus status = HealthStatus.newBuilder()
                .setConnected(isAlive)
                .build();

        responseObserver.onNext(status);
        responseObserver.onCompleted();
    }

    /**
     * Removes an instance from a consumer group.
     *
     * Rather than reassigning only the leaving instance's partitions, this drops every session in the
     * group; the remaining instances see a {@code NOT_FOUND} from listen or a failed ack or pulse, and must
     * {@code join} again. Committed offsets
     * are untouched. If the group is rebalancing, blocks the calling thread for up to three 10-second
     * retries before failing.
     *
     * @throws RuntimeException if the group is still rebalancing after the retries
     */
    @Override
    public void leave(RpcConsumerMetadata request, StreamObserver<HealthStatus> responseObserver) {

        grpcAuth.requireTenant(request.getUser());
        consumerService.validateListener(request.getUser(), request.getTopic(), request.getConsumerGroup());
        log.info("Consumer instance removing → group={}, instance={}, topic={}",
                request.getConsumerGroup(), request.getInstanceId(), request.getTopic());

        String consumerStatusKey = request.getUser() + ";" + request.getTopic() + ";" + request.getConsumerGroup();
        int retries = 3;

        while(consumerStateMap.computeIfAbsent(consumerStatusKey, t -> ConsumerState.IDLE) == ConsumerState.REBALANCING) {
            if(retries == 0)
                throw new RuntimeException("Could not disconnect, consumer=" + request.getConsumerGroup() + " is re-balancing. Please retry after a while");

            try {
                Thread.sleep(10000L);
            } catch (InterruptedException e) {
                log.error(e.getMessage(), e);
            } finally {
                retries = retries - 1;
            }
        }

        HealthStatus status = HealthStatus.newBuilder()
                .setConnected(false)
                .build();
        consumerStateMap.put(consumerStatusKey, ConsumerState.REBALANCING);

        // Return if live user not found
        if(!activeListeners.containsKey(request.getUser())) {
            responseObserver.onNext(status);
            responseObserver.onCompleted();
            consumerStateMap.put(consumerStatusKey, ConsumerState.IDLE);
            return;
        }
        LiveListener liveListener = activeListeners.get(request.getUser());

        // Return if live topic not found
        if(!liveListener.getTopics().containsKey(request.getTopic())) {
            responseObserver.onNext(status);
            responseObserver.onCompleted();
            consumerStateMap.put(consumerStatusKey, ConsumerState.IDLE);
            return;
        }
        LiveTopic liveTopic = liveListener.getTopics().get(request.getTopic());

        // Return if live consumer not found
        if(!liveTopic.getConsumerGroups().containsKey(request.getConsumerGroup())) {
            responseObserver.onNext(status);
            responseObserver.onCompleted();
            consumerStateMap.put(consumerStatusKey, ConsumerState.IDLE);
            return;
        }
        LiveConsumerGroup liveConsumerGroup = liveTopic.getConsumerGroups().get(request.getConsumerGroup());

        // Remove all sessions linked to the consumer
        // When one instance leaves, we clear all the instances for ease
        // The remaining instances find their sessions gone on their next listen, ack or pulse, and rejoin
        dropGroupSessions(liveConsumerGroup);

        responseObserver.onNext(status);
        responseObserver.onCompleted();
        consumerStateMap.put(consumerStatusKey, ConsumerState.IDLE);
    }

    /**
     * Translates missing tenant, topic and consumer group errors into gRPC {@code NOT_FOUND} statuses,
     * and authentication failures into {@code UNAUTHENTICATED} or {@code PERMISSION_DENIED}.
     */
    @GrpcAdvice
    public static class GlobalGrpcExceptionHandler {

        @GrpcExceptionHandler(GrpcAuth.Denied.class)
        public StatusRuntimeException handleDenied(GrpcAuth.Denied ex) {
            return ex.status().asRuntimeException();
        }

        @GrpcExceptionHandler(UserNotFoundException.class)
        public StatusRuntimeException handleUnknown(UserNotFoundException ex) {
            return StatusProto.toStatusRuntimeException(
                    Status.newBuilder()
                            .setCode(io.grpc.Status.NOT_FOUND.getCode().value())
                            .setMessage(ex.getMessage())
                            .build()
            );
        }

        @GrpcExceptionHandler(TopicNotFoundException.class)
        public StatusRuntimeException handleUnknown(TopicNotFoundException ex) {
            return StatusProto.toStatusRuntimeException(
                    Status.newBuilder()
                            .setCode(io.grpc.Status.NOT_FOUND.getCode().value())
                            .setMessage(ex.getMessage())
                            .build()
            );
        }

        @GrpcExceptionHandler(ConsumerNotFoundException.class)
        public StatusRuntimeException handleUnknown(ConsumerNotFoundException ex) {
            return StatusProto.toStatusRuntimeException(
                    Status.newBuilder()
                            .setCode(io.grpc.Status.NOT_FOUND.getCode().value())
                            .setMessage(ex.getMessage())
                            .build()
            );
        }
    }

}
