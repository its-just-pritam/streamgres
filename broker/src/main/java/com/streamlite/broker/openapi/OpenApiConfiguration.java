package com.streamlite.broker.openapi;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.media.ObjectSchema;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.servers.Server;
import io.swagger.v3.oas.models.tags.Tag;
import com.fasterxml.jackson.databind.JsonNode;
import org.springdoc.core.utils.SpringDocUtils;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * Top-level OpenAPI metadata for the broker's REST API.
 *
 * The spec is served at {@code /v3/api-docs} (JSON) and {@code /v3/api-docs.yaml}, with Swagger UI at
 * {@code /swagger-ui.html}. Operations and schemas come from the annotations on the controllers and DTOs.
 * The gRPC consumer API is not part of this spec; its contract is the {@code .proto} file.
 */
@Configuration
public class OpenApiConfiguration {

    /** Name of the security scheme for the signed-request headers checked by {@code ClientAuthInterceptor}. */
    public static final String SIGNED_REQUEST = "signedRequest";

    /** Tag names shared by the controllers, so the spec groups operations consistently. */
    public static final String TAG_INGESTION = "Ingestion";
    public static final String TAG_TOPICS = "Topics";
    public static final String TAG_CONSUMERS = "Consumer groups";
    public static final String TAG_PLATFORM = "Platform (web console)";
    public static final String TAG_LIVE = "Live consumer (web console)";

    static {
        // Free-form JSON fields (e.g. a topic's schema definition) are plain objects in the spec
        SpringDocUtils.getConfig().replaceWithSchema(JsonNode.class, new ObjectSchema());
    }

    /** Builds the API info, tags and the signed-request security scheme. */
    @Bean
    public OpenAPI streamgresOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("Streamgres Broker REST API")
                        .version("v1")
                        .description("""
                                REST API of the Streamgres broker: produce messages, manage topics and \
                                consumer groups, and the read/inspect endpoints used by the web console.

                                Message consumption (join, listen, ack, leave) is served over gRPC on port 9090 \
                                and is not described here.

                                Error bodies: the Ingestion, Topics and Consumer groups endpoints return the \
                                error message as plain text; the web-console endpoints return \
                                `{"error": "<message>"}`.""")
                        .license(new License().name("See LICENSE in the repository")))
                .servers(List.of(new Server().url("http://localhost:8080").description("Local broker (docker compose)")))
                .tags(List.of(
                        new Tag().name(TAG_INGESTION).description("Produce messages to a topic"),
                        new Tag().name(TAG_TOPICS).description("Create, inspect and delete topics"),
                        new Tag().name(TAG_CONSUMERS).description("Create, inspect and delete consumer groups and their committed offsets"),
                        new Tag().name(TAG_PLATFORM).description("Read models and offset management used by the web console"),
                        new Tag().name(TAG_LIVE).description("Consume a group from the browser over Server-Sent Events")))
                .components(new Components()
                        .addSecuritySchemes(SIGNED_REQUEST, new SecurityScheme()
                                .type(SecurityScheme.Type.APIKEY)
                                .in(SecurityScheme.In.HEADER)
                                .name("X-Signature")
                                .description("""
                                        RSA (SHA256withRSA) signature, base64-encoded, over \
                                        `tenantId|timestamp|METHOD|requestURI|base64(sha256(body))`, verified against \
                                        the tenant's stored public key. Must be sent together with the `X-Tenant-Id` \
                                        and `X-Timestamp` headers. Currently enforced only on `/user/{tenantId}/test`.""")));
    }
}
