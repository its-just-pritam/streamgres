package com.streamlite.broker.topic.model;

import org.hibernate.type.SqlTypes;
import org.hibernate.annotations.JdbcTypeCode;
import com.fasterxml.jackson.databind.JsonNode;
import com.streamlite.broker.topic.dto.TopicRequest;
import com.vladmihalcea.hibernate.type.json.JsonType;
import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.Type;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.UUID;

/**
 * A soft-deleted {@code compact} topic, kept in {@code deleted_topic_metadata}.
 *
 * Its partition tables and data are kept, but it no longer appears as a topic. While a row exists the
 * same user cannot reuse the name for a new topic until the topic is hard-deleted; other users can. Fields mirror
 * {@link TopicMetadata}.
 */
@Entity
@Table(name = "deleted_topic_metadata")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class DeletedTopicMetadata {

    @Id
    @GeneratedValue(strategy = GenerationType.AUTO)
    @Column(nullable = false, columnDefinition = "uuid DEFAULT gen_random_uuid()")
    private UUID id;

    @Column(name = "topic_name", nullable = false)
    private String topicName;

    @Column(columnDefinition = "text")
    private String description;

    @Column(columnDefinition = "text")
    private String environment;

    @Column(columnDefinition = "userId")
    private UUID userId;

    @Column(nullable = false, columnDefinition = "integer")
    private Integer partitions;

    @Column(nullable = false)
    private Integer replicationFactor;

    @Column(columnDefinition = "integer")
    private Integer retentionHours;

    @Convert(converter = CleanupPolicy.JpaConverter.class)
    @Column(columnDefinition = "text")
    private CleanupPolicy cleanupPolicy;

    @Convert(converter = TopicType.JpaConverter.class)
    @Column(columnDefinition = "text")
    private TopicType type;

    @Convert(converter = SchemaType.JpaConverter.class)
    @Column(columnDefinition = "text")
    private SchemaType schemaType;

    @Type(JsonType.class)
    @Column(columnDefinition = "jsonb")
    private JsonNode schemaDefinition;

    @Column(columnDefinition = "text")
    private String ownerTeam;

    /** Stored as a PostgreSQL {@code text[]}; Hibernate 6 maps {@code String[]} to SQL arrays natively. */
    @SuppressWarnings("JpaAttributeTypeInspection") // JPA spec doesn't list String[] as basic; Hibernate supports it
    @JdbcTypeCode(SqlTypes.ARRAY)
    @Column(name = "tags", columnDefinition = "text[]")
    private String[] tags;

    /** Time of the soft delete, not of the original topic creation. */
    @CreationTimestamp
    @Column(name = "created_at", columnDefinition = "timestamptz default now()")
    private OffsetDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", columnDefinition = "timestamptz default now()")
    private OffsetDateTime updatedAt;

}
