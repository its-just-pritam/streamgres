package com.streamlite.broker.consumer.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Persistent committed offset of a consumer group on one partition (table {@code consumer_metadata}).
 *
 * A consumer group is stored as one row per topic partition; rows are created together when the
 * group is added and deleted together when it is removed.
 */
@Entity
@Table(name = "consumer_metadata")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ConsumerMetadata {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(nullable = false, columnDefinition = "uuid DEFAULT gen_random_uuid()")
    private UUID id;

    /** Consumer group name. */
    @Column(name = "name")
    private String name;

    /** Id of the owning {@link com.streamlite.broker.user.model.TopicUser}. */
    @Column(name = "user_id")
    private UUID userId;

    /** Id of the {@link com.streamlite.broker.topic.model.TopicMetadata} being consumed. */
    @Column(name = "topic_id")
    private UUID topicId;

    @Column(name = "partition_id", nullable = false)
    private Integer partitionId;

    /** Last acknowledged message offset. Reads return messages with a strictly greater offset; only ever moves forward. */
    @Builder.Default
    @Column(name = "partition_offset", nullable = false)
    private Long partitionOffset = 0L;

    /** Despite the column name, holds the session id that last committed an offset for this partition, or {@code null} once released. */
    @Column(name = "leader_broker", columnDefinition = "text")
    private String leaderBroker;

    @CreationTimestamp
    @Column(name = "created_at", columnDefinition = "timestamptz default now()")
    private OffsetDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", columnDefinition = "timestamptz default now()")
    private OffsetDateTime updatedAt;
}
