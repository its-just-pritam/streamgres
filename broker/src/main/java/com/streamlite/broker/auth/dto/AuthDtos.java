package com.streamlite.broker.auth.dto;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.OffsetDateTime;

/**
 * Request and response bodies of the {@code /auth} endpoints.
 */
public final class AuthDtos {

    private AuthDtos() {
    }

    @Schema(description = "A new tenant")
    public record RegisterRequest(
            @Schema(description = "Tenant id: 3 to 64 letters, digits, '_' or '-'. Used in every API path", example = "acme")
            String tenantId,
            @Schema(description = "Console password, 8 to 72 bytes", example = "correct horse battery")
            String password,
            @Schema(description = "Optional PEM RSA public key, for signed requests")
            String publicKeyPem) {
    }

    @Schema(description = "Console credentials")
    public record LoginRequest(String tenantId, String password) {
    }

    @Schema(description = "A tenant that was just registered")
    public record RegisterResponse(
            String tenantId,
            @Schema(description = "Client secret for producers (X-Client-Secret header). Shown only once")
            String clientSecret) {
    }

    @Schema(description = "The signed-in tenant")
    public record Me(
            String tenantId,
            OffsetDateTime createdAt,
            @Schema(description = "When the current client secret was generated; null if there is none")
            OffsetDateTime clientSecretCreatedAt,
            @Schema(description = "Whether a public key is registered for signed requests")
            boolean hasPublicKey) {
    }

    @Schema(description = "A newly generated client secret")
    public record ClientSecretResponse(
            @Schema(description = "Shown only once; the previous secret stops working")
            String clientSecret,
            OffsetDateTime createdAt) {
    }
}
