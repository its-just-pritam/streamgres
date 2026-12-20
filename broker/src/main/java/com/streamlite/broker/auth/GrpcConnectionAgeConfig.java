package com.streamlite.broker.auth;

import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.server.serverfactory.GrpcServerConfigurer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Caps how long a gRPC connection on the network port lives, so long-lived {@code listen} and {@code ack}
 * streams reconnect and resend their client secret: {@link GrpcClientAuthInterceptor} checks it once per
 * call, and without a cap a stream would outlive a regenerated secret.
 *
 * After {@code streamgres.grpc.max-connection-age} the server sends HTTP/2 GOAWAY, so new calls use a new
 * connection; calls still open then get {@code streamgres.grpc.max-connection-age-grace} before they are
 * cut off with {@code UNAVAILABLE}. Applied only to the Netty server: the starter's own
 * {@code grpc.server.max-connection-age} would also reach the in-process server, which rejects it.
 */
@Slf4j
@Configuration
public class GrpcConnectionAgeConfig {

    @Bean
    public GrpcServerConfigurer connectionAgeConfigurer(
            @Value("${streamgres.grpc.max-connection-age:1h}") Duration maxAge,
            @Value("${streamgres.grpc.max-connection-age-grace:1m}") Duration grace) {
        return builder -> {
            if (builder instanceof NettyServerBuilder netty) {
                netty.maxConnectionAge(maxAge.toMillis(), TimeUnit.MILLISECONDS)
                        .maxConnectionAgeGrace(grace.toMillis(), TimeUnit.MILLISECONDS);
                log.info("gRPC connections close after {} (grace {}), so clients resend their secret", maxAge, grace);
            }
        };
    }
}
