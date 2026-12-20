package com.streamlite.broker.topic.repository;

import com.streamlite.broker.topic.model.TopicMetadata;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Access to live (not deleted) topics in {@code topic_metadata}. Topic names are unique per user.
 */
@Repository
public interface TopicMetadataRepository extends JpaRepository<TopicMetadata, UUID> {

    @Override
    Optional<TopicMetadata> findById(UUID uuid);

    /** Looks up a user's topic by name. */
    @Query("select t from TopicMetadata t where t.userId = :userId and t.topicName = :topicName")
    Optional<TopicMetadata> findByUserIdAndTopicName(@Param("userId") UUID userId, @Param("topicName") String topicName);

    /** Looks up a topic by its tenant's id and its name in one query; empty if either does not exist. */
    @Query("select t from TopicMetadata t, User u where u.tenantId = :tenantId and t.userId = u.id and t.topicName = :topicName")
    Optional<TopicMetadata> findByTenantIdAndTopicName(@Param("tenantId") String tenantId, @Param("topicName") String topicName);

    /** Returns all live topics owned by a user. */
    @Query("select t from TopicMetadata t where t.userId = :userId")
    List<TopicMetadata> findByUserId(@Param("userId") UUID userId);
}
