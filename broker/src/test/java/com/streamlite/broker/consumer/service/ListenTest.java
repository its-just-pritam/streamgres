package com.streamlite.broker.consumer.service;

import com.streamlite.broker.auth.GrpcAuth;
import com.streamlite.broker.consumer.dto.session.LivePartition;
import com.streamlite.broker.grpc.Heartbeat;
import com.streamlite.broker.grpc.RpcConsumerMetadata;
import com.streamlite.broker.grpc.StreamgresMessage;
import com.streamlite.broker.partition.dto.PartitionMessageDto;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static com.streamlite.broker.consumer.ConsumerConnections.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.*;

/**
 * Drives {@code listen} in-process, the way {@code LiveConsumerService} does. The session registry in
 * {@link com.streamlite.broker.consumer.ConsumerConnections} is static, so each test starts and ends with it empty.
 */
class ListenTest {

    private static final String USER = "tenant";
    private static final String TOPIC = "orders";
    private static final String GROUP = "g1";

    private final ConsumerService consumerService = mock(ConsumerService.class);
    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();

    @BeforeEach
    @AfterEach
    void clearRegistries() {
        activeSessions.clear();
        activeListeners.clear();
        consumerStateMap.clear();
    }

    @Test
    void heartbeatDeliversMessagesAsUtf8AndKeepsSessionAlive() {
        OffsetDateTime stale = OffsetDateTime.now().minusSeconds(200);
        LivePartition session = session(stale);
        when(consumerService.fetchMessages(USER, TOPIC, GROUP, 0, LivePartition.DEFAULT_BATCH_SIZE)).thenReturn(List.of(message(7, "héllo ✓")));
        Recorder out = new Recorder();

        service(false).listen(out).onNext(heartbeat(session));

        assertThat(out.items).singleElement().satisfies(m -> {
            assertThat(m.getOffset()).isEqualTo(7);
            assertThat(m.getMessage().toStringUtf8()).isEqualTo("héllo ✓");
        });
        assertThat(out.error).isNull();
        assertThat(session.getLastUpdated()).isAfter(stale);
        assertThat(meterRegistry.counter("streamgres.messages.delivered",
                "user", USER, "topic", TOPIC, "consumer_group", GROUP).count()).isEqualTo(1.0);
    }

    @Test
    void heartbeatReadsTheSessionsBatchSize() {
        LivePartition session = session(OffsetDateTime.now());
        session.setBatchSize(25);
        Recorder out = new Recorder();

        service(false).listen(out).onNext(heartbeat(session));

        verify(consumerService).fetchMessages(USER, TOPIC, GROUP, 0, 25);
    }

    @Test
    void joinRefusesABatchSizeOutOfRangeBeforeTouchingTheGroup() {
        for (int size : new int[]{-1, LivePartition.MAX_BATCH_SIZE + 1}) {
            RpcConsumerMetadata request = RpcConsumerMetadata.newBuilder()
                    .setUser(USER).setTopic(TOPIC).setConsumerGroup(GROUP)
                    .setInstanceId("i1").setBatchSize(size)
                    .build();

            assertThatThrownBy(() -> service(false).join(request, new NoopObserver<>()))
                    .isInstanceOfSatisfying(StatusRuntimeException.class,
                            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
        }
        verifyNoInteractions(consumerService);
        assertThat(consumerStateMap).isEmpty();
    }

    @Test
    void unknownSessionEndsStreamWithNotFound() {
        Recorder out = new Recorder();

        service(false).listen(out).onNext(Heartbeat.newBuilder().setSession("no-such-session").build());

        assertThat(statusOf(out.error)).isEqualTo(Status.Code.NOT_FOUND);
        verifyNoInteractions(consumerService);
    }

    @Test
    void expiredSessionEndsStreamWithNotFound() {
        LivePartition session = session(OffsetDateTime.now().minusSeconds(LivePartition.DEFAULT_TIMEOUT_SECONDS + 1));
        Recorder out = new Recorder();

        service(false).listen(out).onNext(heartbeat(session));

        assertThat(statusOf(out.error)).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(activeSessions).doesNotContainKey(session.getSession());
    }

    @Test
    void anotherTenantsSessionLooksUnknown() {
        LivePartition session = session(OffsetDateTime.now());
        Recorder mine = new Recorder();
        Recorder unknown = new Recorder();

        GrpcAuth.runAs("other-tenant", () -> {
            service(true).listen(mine).onNext(heartbeat(session));
            service(true).listen(unknown).onNext(Heartbeat.newBuilder().setSession("no-such-session").build());
        });

        assertThat(statusOf(mine.error)).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(((StatusRuntimeException) mine.error).getStatus().getDescription())
                .isEqualTo(((StatusRuntimeException) unknown.error).getStatus().getDescription());
        verifyNoInteractions(consumerService);
    }

    @Test
    void readFailureEndsStreamWithMappedStatusAndLaterHeartbeatsAreDropped() {
        LivePartition session = session(OffsetDateTime.now());
        when(consumerService.fetchMessages(any(), any(), any(), anyInt(), anyInt()))
                .thenThrow(new TopicNotFoundException("Topic orders does not exist!"));
        Recorder out = new Recorder();
        StreamObserver<Heartbeat> in = service(false).listen(out);

        in.onNext(heartbeat(session));
        in.onNext(heartbeat(session));
        in.onCompleted();

        assertThat(statusOf(out.error)).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(out.errors).isEqualTo(1);
        assertThat(out.completed).isFalse();
        verify(consumerService, times(1)).fetchMessages(any(), any(), any(), anyInt(), anyInt());
    }

    @Test
    void unexpectedReadFailureIsInternalWithoutDetails() {
        LivePartition session = session(OffsetDateTime.now());
        when(consumerService.fetchMessages(any(), any(), any(), anyInt(), anyInt()))
                .thenThrow(new IllegalStateException("connection pool exhausted"));
        Recorder out = new Recorder();

        service(false).listen(out).onNext(heartbeat(session));

        assertThat(statusOf(out.error)).isEqualTo(Status.Code.INTERNAL);
        assertThat(((StatusRuntimeException) out.error).getStatus().getDescription()).doesNotContain("pool");
    }

    @Test
    void clientCancelIsNotEchoedBack() {
        Recorder out = new Recorder();
        StreamObserver<Heartbeat> in = service(false).listen(out);

        in.onError(Status.CANCELLED.asRuntimeException());
        in.onCompleted();

        assertThat(out.errors).isZero();
        assertThat(out.completed).isFalse();
    }

    private static final class NoopObserver<T> implements StreamObserver<T> {
        @Override public void onNext(T value) { }
        @Override public void onError(Throwable t) { }
        @Override public void onCompleted() { }
    }

    private ConsumerStreamingServiceImpl service(boolean authRequired) {
        ConsumerStreamingServiceImpl service = new ConsumerStreamingServiceImpl();
        ReflectionTestUtils.setField(service, "consumerService", consumerService);
        ReflectionTestUtils.setField(service, "meterRegistry", meterRegistry);
        ReflectionTestUtils.setField(service, "grpcAuth", new GrpcAuth(authRequired));
        return service;
    }

    private static LivePartition session(OffsetDateTime lastUpdated) {
        LivePartition p = new LivePartition();
        p.setUser(USER);
        p.setTopic(TOPIC);
        p.setConsumer(GROUP);
        p.setPartition(0);
        p.setOffset(0L);
        p.setInstanceId("i1");
        p.setSession(UUID.randomUUID().toString());
        p.setTimeout(LivePartition.DEFAULT_TIMEOUT_SECONDS);
        p.setLastUpdated(lastUpdated);
        activeSessions.put(p.getSession(), p);
        return p;
    }

    private static Heartbeat heartbeat(LivePartition session) {
        return Heartbeat.newBuilder().setSession(session.getSession()).build();
    }

    private static PartitionMessageDto message(long offset, String value) {
        return PartitionMessageDto.builder().offset(offset).msgValue(value).timestamp(OffsetDateTime.now()).build();
    }

    private static Status.Code statusOf(Throwable t) {
        assertThat(t).isInstanceOf(StatusRuntimeException.class);
        return ((StatusRuntimeException) t).getStatus().getCode();
    }

    private static class Recorder implements StreamObserver<StreamgresMessage> {
        final List<StreamgresMessage> items = new ArrayList<>();
        Throwable error;
        int errors;
        boolean completed;
        @Override public void onNext(StreamgresMessage value) { items.add(value); }
        @Override public void onError(Throwable t) { error = t; errors++; }
        @Override public void onCompleted() { completed = true; }
    }
}
