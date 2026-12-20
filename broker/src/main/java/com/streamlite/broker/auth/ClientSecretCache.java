package com.streamlite.broker.auth;

import com.streamlite.broker.user.repository.UserRepository;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Resolves a client secret to its tenant without a database query on every gRPC call.
 *
 * Keyed by the secret's SHA-256 hash, so plaintext secrets are never kept. Only valid secrets are
 * cached. An entry is trusted for {@link #TTL_MS}, then re-read, so a secret rotated through another
 * broker instance stops working here within that time; rotation through this instance evicts at
 * once ({@link #evictTenant}).
 */
@Component
public class ClientSecretCache {

    static final long TTL_MS = 60_000;
    private static final int SWEEP_ABOVE = 10_000;

    private record Entry(String tenantId, long loadedAt) {}

    private final Map<String, Entry> byHash = new ConcurrentHashMap<>();
    private final UserRepository userRepository;
    private final Credentials credentials;

    public ClientSecretCache(UserRepository userRepository, Credentials credentials) {
        this.userRepository = userRepository;
        this.credentials = credentials;
    }

    /** @return the tenant whose current client secret is {@code secret}, if any */
    public Optional<String> tenantFor(String secret) {
        if (secret == null || secret.isBlank()) return Optional.empty();
        String hash = credentials.hashClientSecret(secret.trim());
        long now = System.currentTimeMillis();

        Entry cached = byHash.get(hash);
        if (cached != null && now - cached.loadedAt() < TTL_MS) return Optional.of(cached.tenantId());

        Optional<String> tenant = userRepository.findTenantIdByClientSecretHash(hash);
        if (tenant.isPresent()) {
            if (byHash.size() > SWEEP_ABOVE) byHash.values().removeIf(e -> now - e.loadedAt() >= TTL_MS);
            byHash.put(hash, new Entry(tenant.get(), now));
        } else if (cached != null) {
            byHash.remove(hash);
        }
        return tenant;
    }

    /** Forgets the tenant's cached secret, e.g. after it was rotated. */
    public void evictTenant(String tenantId) {
        byHash.values().removeIf(e -> e.tenantId().equals(tenantId));
    }
}
