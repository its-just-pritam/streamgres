package com.streamlite.broker.auth;

import com.streamlite.broker.auth.dto.AuthDtos.*;
import com.streamlite.broker.user.model.User;
import com.streamlite.broker.user.repository.UserRepository;
import lombok.Getter;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.regex.Pattern;

/**
 * Registration, login and client-secret management for tenants in {@code app_user}.
 */
@Service
public class AuthService {

    private static final Pattern TENANT_ID = Pattern.compile("[A-Za-z0-9_-]{3,64}");

    private final UserRepository userRepository;
    private final Credentials credentials;
    private final ClientSecretCache clientSecretCache;

    public AuthService(UserRepository userRepository, Credentials credentials, ClientSecretCache clientSecretCache) {
        this.userRepository = userRepository;
        this.credentials = credentials;
        this.clientSecretCache = clientSecretCache;
    }

    /** An authentication failure, carrying the HTTP status to answer with. */
    @Getter
    public static class AuthException extends RuntimeException {
        private final HttpStatus status;

        public AuthException(HttpStatus status, String message) {
            super(message);
            this.status = status;
        }
    }

    /**
     * Creates a tenant with a console password and a first client secret.
     *
     * @return the tenant id and the client secret, which is not stored in clear and cannot be shown again
     * @throws AuthException 400 for an invalid tenant id, password or key; 409 if the tenant id is taken
     */
    @Transactional
    public RegisterResponse register(RegisterRequest request) {
        String tenantId = request.tenantId() == null ? "" : request.tenantId().trim();
        if (!TENANT_ID.matcher(tenantId).matches())
            throw new AuthException(HttpStatus.BAD_REQUEST, "Tenant id must be 3 to 64 letters, digits, '_' or '-'");
        checkPassword(request.password());

        String publicKey = request.publicKeyPem() == null || request.publicKeyPem().isBlank() ? null : request.publicKeyPem().trim();
        if (publicKey != null) {
            try {
                PemUtils.parsePublicKey(publicKey);
            } catch (Exception e) {
                throw new AuthException(HttpStatus.BAD_REQUEST, "Public key must be a PEM RSA public key (BEGIN PUBLIC KEY)");
            }
        }

        if (userRepository.findByTenantId(tenantId).isPresent())
            throw new AuthException(HttpStatus.CONFLICT, "Tenant " + tenantId + " already exists");

        String secret = credentials.newClientSecret();
        User user = User.builder()
                .tenantId(tenantId)
                .passwordHash(credentials.hashPassword(request.password()))
                .publicKeyPem(publicKey)
                .clientSecretHash(credentials.hashClientSecret(secret))
                .clientSecretCreatedAt(OffsetDateTime.now())
                .build();
        try {
            userRepository.saveAndFlush(user);
        } catch (DataIntegrityViolationException e) {
            throw new AuthException(HttpStatus.CONFLICT, "Tenant " + tenantId + " already exists");
        }
        return new RegisterResponse(tenantId, secret);
    }

    /**
     * Checks console credentials.
     *
     * @return the tenant id to start a session for
     * @throws AuthException 401 with the same message whether the tenant or the password is wrong
     */
    public String login(LoginRequest request) {
        String tenantId = request.tenantId() == null ? "" : request.tenantId().trim();
        User user = userRepository.findByTenantId(tenantId).orElse(null);
        if (!credentials.passwordMatches(request.password(), user == null ? null : user.getPasswordHash()))
            throw new AuthException(HttpStatus.UNAUTHORIZED, "Invalid tenant id or password");
        return user.getTenantId();
    }

    /** The signed-in tenant's profile. */
    public Me me(String tenantId) {
        User user = require(tenantId);
        return new Me(user.getTenantId(), user.getCreatedAt(), user.getClientSecretCreatedAt(), user.getPublicKeyPem() != null);
    }

    /**
     * Replaces the tenant's client secret; the old one stops working at once, for producers and for new
     * gRPC consumer calls. Already open gRPC streams keep running until they reconnect.
     */
    @Transactional
    public ClientSecretResponse rotateClientSecret(String tenantId) {
        User user = require(tenantId);
        String secret = credentials.newClientSecret();
        OffsetDateTime now = OffsetDateTime.now();
        user.setClientSecretHash(credentials.hashClientSecret(secret));
        user.setClientSecretCreatedAt(now);
        userRepository.save(user);
        // Evict now and again after commit, so a lookup racing the commit cannot re-cache the old secret
        clientSecretCache.evictTenant(tenantId);
        if (TransactionSynchronizationManager.isSynchronizationActive())
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    clientSecretCache.evictTenant(tenantId);
                }
            });
        return new ClientSecretResponse(secret, now);
    }

    private User require(String tenantId) {
        return userRepository.findByTenantId(tenantId)
                .orElseThrow(() -> new AuthException(HttpStatus.UNAUTHORIZED, "Tenant " + tenantId + " no longer exists"));
    }

    /** BCrypt only reads the first 72 bytes, so longer passwords are refused rather than silently cut. */
    private static void checkPassword(String password) {
        if (password == null || password.length() < 8)
            throw new AuthException(HttpStatus.BAD_REQUEST, "Password must be at least 8 characters");
        if (password.getBytes(StandardCharsets.UTF_8).length > 72)
            throw new AuthException(HttpStatus.BAD_REQUEST, "Password must be at most 72 bytes");
    }
}
