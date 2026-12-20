package com.streamlite.broker.user.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * A tenant of the broker. Topics and consumer groups belong to a user, referenced by {@link #id}.
 */
@Entity
@Table(name = "app_user")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class User {

    @Id
    @GeneratedValue(strategy = GenerationType.AUTO)
    @Column(nullable = false, columnDefinition = "uuid DEFAULT gen_random_uuid()")
    private UUID id;

    /** External identifier used in request paths and the {@code X-Tenant-Id} header. */
    @Column(name = "tenant_id", nullable = false)
    private String tenantId;

    @CreationTimestamp
    @Column(name = "created_at", columnDefinition = "timestamptz default now()")
    private OffsetDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", columnDefinition = "timestamptz default now()")
    private OffsetDateTime updatedAt;

    /**
     * PEM-encoded RSA public key used to verify the {@code X-Signature} header of signed requests.
     * Optional: tenants registered from the console have none until they add one.
     */
    @Column(name = "public_key_pem")
    private String publicKeyPem;

    /** BCrypt hash of the console password; {@code null} means the tenant cannot log in to the console. */
    @JsonIgnore
    @Column(name = "password_hash")
    private String passwordHash;

    /** SHA-256 (hex) of the client secret used by producers; {@code null} until one is generated. */
    @JsonIgnore
    @Column(name = "client_secret_hash")
    private String clientSecretHash;

    /** When the current client secret was generated. */
    @Column(name = "client_secret_created_at")
    private OffsetDateTime clientSecretCreatedAt;

}
