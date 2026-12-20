package com.streamlite.broker.auth;

import com.streamlite.broker.auth.dto.AuthDtos.*;
import com.streamlite.broker.openapi.OpenApiConfiguration;
import com.streamlite.broker.openapi.ErrorResponse;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.security.SecurityRequirements;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Console registration and login, under {@code /auth}.
 *
 * Register and login answer with an HttpOnly session cookie ({@link SessionTokenService#COOKIE});
 * the body of login also carries the token for API clients that prefer a bearer header.
 * Errors are {@code {"error": message}}.
 */
@RestController
@RequestMapping("/auth")
@Tag(name = OpenApiConfiguration.TAG_AUTH)
public class AuthController {

    private final AuthService authService;
    private final SessionTokenService sessions;

    public AuthController(AuthService authService, SessionTokenService sessions) {
        this.authService = authService;
        this.sessions = sessions;
    }

    @Operation(summary = "Register a tenant",
            description = "Creates the tenant, signs it in and returns its first client secret, which is shown only once.")
    @ApiResponse(responseCode = "201", description = "Registered and signed in")
    @ApiResponse(responseCode = "400", description = "Invalid tenant id, password or public key", content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
    @ApiResponse(responseCode = "409", description = "Tenant id already taken", content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
    @SecurityRequirements
    @PostMapping("/register")
    public ResponseEntity<RegisterResponse> register(@RequestBody RegisterRequest request) {
        RegisterResponse registered = authService.register(request);
        return ResponseEntity.status(HttpStatus.CREATED)
                .header(HttpHeaders.SET_COOKIE, sessions.cookie(sessions.issue(registered.tenantId())).toString())
                .body(registered);
    }

    @Operation(summary = "Log in", description = "Starts a console session: sets the session cookie and returns the token.")
    @ApiResponse(responseCode = "200", description = "Signed in")
    @ApiResponse(responseCode = "401", description = "Wrong tenant id or password", content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
    @SecurityRequirements
    @PostMapping("/login")
    public ResponseEntity<Map<String, Object>> login(@RequestBody LoginRequest request) {
        String tenantId = authService.login(request);
        String token = sessions.issue(tenantId);
        return ResponseEntity.ok()
                .header(HttpHeaders.SET_COOKIE, sessions.cookie(token).toString())
                .body(Map.of("tenantId", tenantId, "token", token, "expiresInSeconds", sessions.ttl().toSeconds()));
    }

    @Operation(summary = "Log out", description = "Clears the session cookie. Tokens already issued stay valid until they expire.")
    @ApiResponse(responseCode = "204", description = "Signed out")
    @SecurityRequirements
    @PostMapping("/logout")
    public ResponseEntity<Void> logout() {
        return ResponseEntity.noContent()
                .header(HttpHeaders.SET_COOKIE, sessions.clearedCookie().toString())
                .build();
    }

    @Operation(summary = "Current tenant", security = @SecurityRequirement(name = OpenApiConfiguration.SESSION))
    @ApiResponse(responseCode = "200", description = "The signed-in tenant")
    @ApiResponse(responseCode = "401", description = "Not signed in", content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
    @GetMapping("/me")
    public Me me(@Parameter(hidden = true) @RequestAttribute(AuthSupport.TENANT_ATTRIBUTE) String tenantId) {
        return authService.me(tenantId);
    }

    @Operation(summary = "Generate a new client secret",
            description = "Replaces the tenant's client secret. The previous one stops working immediately. The new one is shown only once.",
            security = @SecurityRequirement(name = OpenApiConfiguration.SESSION))
    @ApiResponse(responseCode = "200", description = "The new secret")
    @ApiResponse(responseCode = "401", description = "Not signed in", content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
    @PostMapping("/client-secret")
    public ClientSecretResponse rotateClientSecret(@Parameter(hidden = true) @RequestAttribute(AuthSupport.TENANT_ATTRIBUTE) String tenantId) {
        return authService.rotateClientSecret(tenantId);
    }

    @ExceptionHandler(AuthService.AuthException.class)
    public ResponseEntity<Map<String, String>> handle(AuthService.AuthException e) {
        return ResponseEntity.status(e.getStatus()).body(Map.of("error", e.getMessage()));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Map<String, String>> handle(HttpMessageNotReadableException e) {
        return ResponseEntity.badRequest().body(Map.of("error", "Request body must be JSON"));
    }
}
