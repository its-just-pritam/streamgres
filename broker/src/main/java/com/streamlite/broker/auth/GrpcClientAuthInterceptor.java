package com.streamlite.broker.auth;

import com.streamlite.broker.grpc.ConsumerStreamingServiceGrpc;
import io.grpc.*;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.server.interceptor.GrpcGlobalServerInterceptor;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Authenticates gRPC consumers with the tenant's client secret, sent as {@code x-client-secret}
 * call metadata (the same secret producers send as the {@code X-Client-Secret} header).
 *
 * Runs once per call: for the streaming {@code listen} and {@code ack} that is once per stream, not
 * per heartbeat or message. A valid secret puts its tenant into the call's {@link Context}
 * ({@link GrpcAuth#TENANT}), and the service checks every request against it. Only
 * {@code ConsumerStreamingService} is covered; the standard health and reflection services stay open.
 *
 * <ul>
 *   <li>Wrong secret: always rejected with {@code UNAUTHENTICATED}.</li>
 *   <li>No secret, {@code streamgres.auth.grpc-required=true} (default): rejected with {@code UNAUTHENTICATED}.</li>
 *   <li>No secret, {@code false} (warn mode): allowed, with a warning per method at most once a minute.</li>
 * </ul>
 * Every decision is counted in {@code streamgres.grpc.auth} (tags {@code method}, {@code result}).
 */
@Slf4j
@GrpcGlobalServerInterceptor
public class GrpcClientAuthInterceptor implements ServerInterceptor {

    public static final Metadata.Key<String> CLIENT_SECRET =
            Metadata.Key.of("x-client-secret", Metadata.ASCII_STRING_MARSHALLER);
    private static final long WARN_EVERY_MS = 60_000;

    private final ClientSecretCache secrets;
    private final GrpcAuth auth;
    private final MeterRegistry meterRegistry;
    private final Map<String, Long> lastWarning = new ConcurrentHashMap<>();

    public GrpcClientAuthInterceptor(ClientSecretCache secrets, GrpcAuth auth, MeterRegistry meterRegistry) {
        this.secrets = secrets;
        this.auth = auth;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
        MethodDescriptor<Q, R> method = call.getMethodDescriptor();
        if (!ConsumerStreamingServiceGrpc.SERVICE_NAME.equals(method.getServiceName()))
            return next.startCall(call, headers);
        String name = method.getBareMethodName();

        String secret = headers.get(CLIENT_SECRET);
        if (secret == null || secret.isBlank()) {
            if (auth.required()) {
                count(name, "missing-rejected");
                return reject(call, "Missing client secret: send it as x-client-secret metadata");
            }
            count(name, "missing-allowed");
            warnUnauthenticated(name, call);
            return next.startCall(call, headers);
        }

        return secrets.tenantFor(secret)
                .map(tenant -> {
                    count(name, "ok");
                    Context context = Context.current().withValue(GrpcAuth.TENANT, tenant);
                    return Contexts.interceptCall(context, call, headers, next);
                })
                .orElseGet(() -> {
                    count(name, "invalid");
                    return reject(call, "Invalid client secret");
                });
    }

    private <Q, R> ServerCall.Listener<Q> reject(ServerCall<Q, R> call, String message) {
        call.close(Status.UNAUTHENTICATED.withDescription(message), new Metadata());
        return new ServerCall.Listener<>() {};
    }

    private void count(String method, String result) {
        Counter.builder("streamgres.grpc.auth")
                .description("gRPC consumer calls by client-secret check result (ok means the secret was valid)")
                .tag("method", method)
                .tag("result", result)
                .register(meterRegistry)
                .increment();
    }

    private void warnUnauthenticated(String method, ServerCall<?, ?> call) {
        long now = System.currentTimeMillis();
        Long last = lastWarning.get(method);
        if (last != null && now - last < WARN_EVERY_MS) return;
        lastWarning.put(method, now);
        log.warn("gRPC {} called without a client secret from {}. Allowed because streamgres.auth.grpc-required=false; "
                        + "send x-client-secret metadata before enabling it (this warning repeats at most once a minute per method)",
                method, call.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR));
    }
}
