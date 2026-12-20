package com.streamlite.broker.topic.repository;

import com.streamlite.broker.topic.model.DeletedTopicMetadata;
import com.streamlite.broker.topic.model.TopicMetadata;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

/**
 * Access to soft-deleted {@code compact} topics in {@code deleted_topic_metadata}.
 *
 * Lookups are always scoped to one user.
 */
@Repository
public interface DeletedTopicMetadataRepository extends JpaRepository<DeletedTopicMetadata, UUID> {

    /** Returns a user's soft-deleted entries for a topic name (normally at most one). */
    @Query("select t from DeletedTopicMetadata t where t.userId = :userId and t.topicName = :topicName")
    List<DeletedTopicMetadata> findByUserIdAndTopicName(@Param("userId") UUID userId, @Param("topicName") String topicName);

}
