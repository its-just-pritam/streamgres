package com.streamlite.broker.user.model;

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
@Table(name = "topic_user")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TopicUser {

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

    /** PEM-encoded RSA public key used to verify the {@code X-Signature} header of signed requests. */
    @Column(name = "public_key_pem", nullable = false)
    private String publicKeyPem;

}
