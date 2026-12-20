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
 * Metadata of a live topic, one row per topic in {@code topic_metadata}.
 *
 * The messages themselves live in one TimescaleDB hypertable per partition, named
 * {@code <topicName>_partition_<n>} in the owning user's schema
 * ({@link com.streamlite.broker.partition.PartitionTables}). Topic names are unique per user, and
 * different users may use the same name.
 */
@Entity
@Table(name = "topic_metadata")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TopicMetadata {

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

    /** Owning {@link com.streamlite.broker.user.model.User}'s id. */
    @Column(columnDefinition = "userId")
    private UUID userId;

    /** Number of partition tables; fixed at creation. */
    @Builder.Default
    @Column(nullable = false, columnDefinition = "integer default 1")
    private Integer partitions = 1;

    /** Informational only; the broker does not replicate partitions. */
    @Column(nullable = false)
    private Integer replicationFactor;

    /** Retention window in hours. */
    @Builder.Default
    @Column(columnDefinition = "integer default 168")
    private Integer retentionHours = 168;

    /** {@code delete} or {@code compact}; decides what a soft delete keeps. See {@link TopicRequest}. */
    @Convert(converter = CleanupPolicy.JpaConverter.class)
    @Column(columnDefinition = "text")
    private CleanupPolicy cleanupPolicy;

    /** Partition layout, selects the builder, ingester and reader. Currently always {@code classic}. */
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

    @CreationTimestamp
    @Column(name = "created_at", columnDefinition = "timestamptz default now()")
    private OffsetDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", columnDefinition = "timestamptz default now()")
    private OffsetDateTime updatedAt;

    /**
     * Rebuilds the creation request this topic was made from. Used to restore the metadata row
     * when a delete has to be undone.
     */
    public TopicRequest buildRequest() {
        TopicRequest topicRequest = new TopicRequest();
        topicRequest.setDescription(description);
        topicRequest.setEnvironment(environment);
        topicRequest.setPartitions(partitions);
        topicRequest.setReplicationFactor(replicationFactor);
        topicRequest.setRetentionHours(retentionHours);
        topicRequest.setCleanupPolicy(cleanupPolicy);
        topicRequest.setType(type);
        topicRequest.setSchemaType(schemaType);
        topicRequest.setSchemaDefinition(schemaDefinition);
        topicRequest.setOwnerTeam(ownerTeam);
        topicRequest.setTags(Arrays.stream(tags).toList());
        return topicRequest;
    }

    /**
     * Copies this topic into a new {@link DeletedTopicMetadata} row for a {@code compact} soft delete.
     * The id is left to be generated and both timestamps are set to now, so the copy records when the
     * topic was deleted rather than created.
     */
    public DeletedTopicMetadata buildDeletedTopicMetadata() {
        return DeletedTopicMetadata.builder()
                .topicName(topicName)
                .description(description)
                .environment(environment)
                .userId(userId)
                .partitions(partitions)
                .replicationFactor(replicationFactor)
                .retentionHours(retentionHours)
                .cleanupPolicy(cleanupPolicy)
                .type(type)
                .schemaType(schemaType)
                .schemaDefinition(schemaDefinition)
                .ownerTeam(ownerTeam)
                .tags(tags)
                .createdAt(OffsetDateTime.now())
                .updatedAt(OffsetDateTime.now())
                .build();
    }
}
