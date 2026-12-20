package com.streamlite.broker.platform;

import com.streamlite.broker.auth.GrpcAuth;
import com.streamlite.broker.consumer.service.ConsumerStreamingServiceImpl;
import com.streamlite.broker.grpc.*;
import com.streamlite.broker.consumer.exception.ConsumerConflictException;
import com.streamlite.broker.consumer.exception.ConsumerNotFoundException;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.user.exception.UserNotFoundException;
import io.grpc.StatusRuntimeException;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static com.streamlite.broker.consumer.ConsumerConnections.activeSessions;

/**
 * Lets a browser join a consumer group over Server-Sent Events.
 *
 * Each stream is a consumer instance that drives the broker's own gRPC service in-process
 * (join, refresh, listen, ack, leave), so it takes part in rebalancing exactly like
 * a gRPC client would.
 *
 * Streams are polled on a small shared scheduler and tracked by instance id, on this broker
 * only. Delivery to the browser is at-least-once: progress is committed only on ack, and
 * partitions gained in a rebalance are re-read from their committed offset.
 */
@Slf4j
@Service
public class LiveConsumerService {

    private static final long MIN_POLL_MS = 250;
    private static final long REJOIN_BACKOFF_MS = 3000;

    private final ConsumerStreamingServiceImpl streaming;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4, r -> {
        Thread t = new Thread(r, "live-consumer");
        t.setDaemon(true);
        return t;
    });
    private final Map<String, LiveStream> streams = new ConcurrentHashMap<>();

    public LiveConsumerService(ConsumerStreamingServiceImpl streaming) {
        this.streaming = streaming;
    }

    /**
     * Opens a browser consumer instance and starts polling for it.
     *
     * An existing stream with the same instance id is closed first, without leaving the group.
     * The emitter never times out on its own; the stream ends when the client disconnects,
     * {@link #stop} is called, or an error occurs, and then leaves the group.
     *
     * @param instanceId     consumer instance id; a random {@code ui-xxxxxxxx} id when blank
     * @param autoAck        commit each batch as soon as it is sent to the browser
     * @param pollMs         delay between polls, at least 250 ms
     * @param timeoutSeconds session heartbeat timeout registered with the broker, at least 30
     * @return the SSE emitter; the first event is a {@code status} of {@code JOINING}
     */
    public SseEmitter open(String user, String topic, String group, String instanceId, boolean autoAck, long pollMs, long timeoutSeconds) {
        String id = (instanceId == null || instanceId.isBlank()) ? "ui-" + UUID.randomUUID().toString().substring(0, 8) : instanceId;

        LiveStream previous = streams.remove(id);
        if (previous != null) previous.close(false);

        SseEmitter emitter = new SseEmitter(0L);
        RpcConsumerMetadata meta = RpcConsumerMetadata.newBuilder()
                .setUser(user)
                .setTopic(topic)
                .setConsumerGroup(group)
                .setInstanceId(id)
                .setTimeout(Math.max(30, timeoutSeconds))
                .build();

        LiveStream stream = new LiveStream(meta, emitter, autoAck);
        streams.put(id, stream);

        emitter.onCompletion(() -> stream.close(true));
        emitter.onTimeout(() -> stream.close(true));
        emitter.onError(e -> stream.close(true));

        stream.send("status", Map.of("state", "JOINING", "instanceId", id, "autoAck", autoAck));
        stream.future = scheduler.scheduleWithFixedDelay(stream::tick, 0, Math.max(MIN_POLL_MS, pollMs), TimeUnit.MILLISECONDS);
        return emitter;
    }

    /**
     * Commits {@code offset} for the partition held by {@code session}, through the broker's
     * gRPC ack, as {@code user}. The broker never moves the offset backwards.
     *
     * @return {@code false} if the session no longer exists, belongs to another tenant, or does not
     *         hold that partition (a rebalance happened); the live stream picks up its new
     *         assignment on its next poll
     */
    public boolean ack(String user, String session, int partition, long offset) {
        Collector<HealthStatus> out = new Collector<>();
        GrpcAuth.runAs(user, () -> streaming.ack(out).onNext(Acknowledgement.newBuilder()
                .setSession(session)
                .setPartition(partition)
                .setOffset(offset)
                .build()));
        return !out.items.isEmpty() && out.items.get(0).getConnected();
    }

    /**
     * Sends a final {@code LEFT} status, closes the stream, leaves the group asynchronously and
     * completes the SSE response.
     *
     * @return {@code false} if no stream with this instance id is open on this broker
     */
    public boolean stop(String instanceId) {
        LiveStream stream = streams.get(instanceId);
        if (stream == null) return false;
        stream.send("status", Map.of("state", "LEFT", "instanceId", instanceId));
        stream.close(true);
        stream.emitter.complete();
        return true;
    }

    /** Closes all streams (leaving their groups) and stops the scheduler on shutdown. */
    @PreDestroy
    void shutdown() {
        streams.values().forEach(s -> s.close(true));
        scheduler.shutdownNow();
    }

    /** Collects what a gRPC method pushes to its response observer (all calls are synchronous in-process). */
    private static class Collector<T> implements io.grpc.stub.StreamObserver<T> {
        final List<T> items = new ArrayList<>();
        Throwable error;
        @Override public void onNext(T value) { items.add(value); }
        @Override public void onError(Throwable t) { error = t; }
        @Override public void onCompleted() { }
    }

    /**
     * State of one browser consumer instance: its current partition assignment and what has
     * been delivered. {@link #tick} runs on the scheduler and is synchronized; {@link #close}
     * may be called from any thread.
     */
    private class LiveStream {

        final RpcConsumerMetadata meta;
        final SseEmitter emitter;
        final boolean autoAck;
        /** session -> partition */
        final Map<String, Integer> assignment = new LinkedHashMap<>();
        /** partition -> highest offset already sent to the browser */
        final Map<Integer, Long> delivered = new HashMap<>();
        volatile boolean closed;
        volatile ScheduledFuture<?> future;
        boolean everAssigned;
        long nextJoinAttempt;

        LiveStream(RpcConsumerMetadata meta, SseEmitter emitter, boolean autoAck) {
            this.meta = meta;
            this.emitter = emitter;
            this.autoAck = autoAck;
        }

        /**
         * One poll cycle: (re)acquire an assignment, then pull and forward messages; sends a
         * {@code ping} comment when nothing was sent. A broken connection closes the stream; any
         * other failure is reported as an {@code error} event and ends the stream.
         */
        synchronized void tick() {
            if (closed) return;
            // In-process calls skip the gRPC interceptor: act as the stream's (signed-in) tenant
            GrpcAuth.runAs(meta.getUser(), this::tickAsTenant);
        }

        private void tickAsTenant() {
            try {
                ensureAssignment();
                boolean sent = poll();
                if (!sent) emitter.send(SseEmitter.event().comment("ping"));
            } catch (IOException e) {
                // Browser went away
                close(true);
            } catch (Exception e) {
                log.warn("Live consumer {} failed", meta.getInstanceId(), e);
                send("error", Map.of("message", clientMessage(e)));
                close(true);
                emitter.complete();
            }
        }

        /**
         * Keeps the instance assigned. Does nothing while every held session is still registered.
         * Otherwise it first tries {@code refresh} (if it was assigned before), then {@code join},
         * at most once every 3 seconds. A join that is answered with REBALANCING is retried
         * later. A join that yields no partition puts the stream in IDLE, and it then stays idle
         * until the browser opens a new stream.
         */
        private void ensureAssignment() {
            boolean healthy = !assignment.isEmpty() && assignment.keySet().stream().allMatch(activeSessions::containsKey);
            if (healthy) return;

            // Sessions were dropped by a rebalance: ask which partitions are ours now
            if (everAssigned) {
                List<PartitionAssignmentMetadata> refreshed = call(c -> streaming.refresh(meta, c));
                if (applyAssignment(refreshed)) return;
            }

            // Not a member (first start, or the group was reset by another instance leaving): join
            long now = System.currentTimeMillis();
            if (!assignment.isEmpty() || !everAssigned) {
                if (now < nextJoinAttempt) return;
                nextJoinAttempt = now + REJOIN_BACKOFF_MS;
                List<PartitionAssignmentMetadata> joined = call(c -> streaming.join(meta, c));
                if (applyAssignment(joined)) return;
                if (joined.stream().anyMatch(a -> "REBALANCING".equals(a.getConsumerStatus()))) {
                    send("status", Map.of("state", "REBALANCING", "instanceId", meta.getInstanceId()));
                    return;
                }
                // Joined, but more members than partitions: stay idle until the user rejoins
                assignment.clear();
                delivered.clear();
                everAssigned = true;
                send("assignment", Map.of("instanceId", meta.getInstanceId(), "partitions", List.of()));
                send("status", Map.of("state", "IDLE", "instanceId", meta.getInstanceId(),
                        "message", "No partition assigned: the group has more members than partitions"));
            }
        }

        /** @return true if the response contained at least one live assignment for this instance */
        private boolean applyAssignment(List<PartitionAssignmentMetadata> response) {
            List<PartitionAssignmentMetadata> active = response.stream()
                    .filter(a -> "ACTIVE".equals(a.getConsumerStatus()) && !a.getSession().isEmpty())
                    .sorted(Comparator.comparingInt(PartitionAssignmentMetadata::getPartition))
                    .toList();
            if (active.isEmpty()) return false;

            Set<Integer> before = new HashSet<>(assignment.values());
            assignment.clear();
            active.forEach(a -> assignment.put(a.getSession(), a.getPartition()));
            // Forget delivery progress on partitions we just gained, so uncommitted messages are shown again
            delivered.keySet().removeIf(p -> !before.contains(p) || !assignment.containsValue(p));
            everAssigned = true;

            List<Map<String, Object>> partitions = active.stream()
                    .map(a -> Map.<String, Object>of("partition", a.getPartition(), "session", a.getSession()))
                    .toList();
            send("assignment", Map.of("instanceId", meta.getInstanceId(), "partitions", partitions));
            send("status", Map.of("state", "CONSUMING", "instanceId", meta.getInstanceId()));
            return true;
        }

        /**
         * For each held session: fetch the next batch via {@code listen}, whose heartbeat also keeps the
         * session alive (so no separate {@code pulse} is needed), and send
         * messages above the highest offset already delivered on that partition. With auto-ack
         * the highest sent offset is committed immediately.
         *
         * @return {@code true} if at least one message was sent
         */
        private boolean poll() {
            boolean sent = false;
            for (Map.Entry<String, Integer> entry : new ArrayList<>(assignment.entrySet())) {
                String session = entry.getKey();
                int partition = entry.getValue();

                Collector<StreamgresMessage> out = new Collector<>();
                streaming.listen(out).onNext(Heartbeat.newBuilder().setSession(session).build());

                long last = delivered.getOrDefault(partition, Long.MIN_VALUE);
                long highest = last;
                for (StreamgresMessage m : out.items) {
                    if (m.getOffset() <= last) continue;
                    Map<String, Object> event = new LinkedHashMap<>();
                    event.put("partition", m.getPartition());
                    event.put("offset", m.getOffset());
                    event.put("key", m.getKey());
                    event.put("value", m.getMessage().toStringUtf8());
                    event.put("timestamp", Instant.ofEpochSecond(m.getTimestamp().getSeconds(), m.getTimestamp().getNanos()).toString());
                    event.put("session", session);
                    event.put("acked", autoAck);
                    send("message", event);
                    highest = Math.max(highest, m.getOffset());
                    sent = true;
                }

                if (highest > last) {
                    delivered.put(partition, highest);
                    if (autoAck) ack(meta.getUser(), session, partition, highest);
                }
            }
            return sent;
        }

        /** Invokes a unary gRPC method in-process and returns everything it emitted. */
        private <T> List<T> call(java.util.function.Consumer<Collector<T>> rpc) {
            Collector<T> c = new Collector<>();
            rpc.accept(c);
            return c.items;
        }

        /** Sends a named SSE event; a failed send closes the stream (and leaves the group). */
        void send(String name, Object data) {
            if (closed) return;
            try {
                emitter.send(SseEmitter.event().name(name).data(data));
            } catch (IOException | IllegalStateException e) {
                close(true);
            }
        }

        /**
         * Idempotently stops polling and unregisters the stream. With {@code leave} and a current
         * assignment, calls the broker's {@code leave} on the scheduler, which resets the whole
         * group so the other members rejoin. Does not complete the emitter.
         */
        void close(boolean leave) {
            if (closed) return;
            closed = true;
            streams.remove(meta.getInstanceId(), this);
            ScheduledFuture<?> f = future;
            if (f != null) f.cancel(false);
            if (leave && !assignment.isEmpty()) {
                // Note: the broker's leave() resets the whole group; other members rejoin on their next heartbeat
                // leave() may wait while the group rebalances, so never run it on a request thread
                scheduler.execute(() -> {
                    try {
                        GrpcAuth.runAs(meta.getUser(), () -> streaming.leave(meta, new Collector<>()));
                    } catch (Exception e) {
                        log.warn("Live consumer {} could not leave cleanly: {}", meta.getInstanceId(), e.getMessage());
                    }
                });
            }
        }
    }

    /**
     * The text shown to the browser for a failed live consumer: the message of a broker error that is
     * meant for clients (unknown tenant, topic or group, a conflict, an auth refusal), otherwise a
     * generic one. Other failures can carry SQL or internal details, which belong in the log only.
     */
    static String clientMessage(Throwable e) {
        if (e instanceof UserNotFoundException || e instanceof TopicNotFoundException
                || e instanceof ConsumerNotFoundException || e instanceof ConsumerConflictException)
            return e.getMessage();
        if (e instanceof StatusRuntimeException sre && sre.getStatus().getDescription() != null
                && CLIENT_STATUSES.contains(sre.getStatus().getCode()))
            return sre.getStatus().getDescription();
        return "Live consumer failed. See the broker logs.";
    }

    private static final Set<io.grpc.Status.Code> CLIENT_STATUSES = EnumSet.of(
            io.grpc.Status.Code.NOT_FOUND, io.grpc.Status.Code.ALREADY_EXISTS,
            io.grpc.Status.Code.FAILED_PRECONDITION, io.grpc.Status.Code.INVALID_ARGUMENT,
            io.grpc.Status.Code.UNAUTHENTICATED, io.grpc.Status.Code.PERMISSION_DENIED);
}
