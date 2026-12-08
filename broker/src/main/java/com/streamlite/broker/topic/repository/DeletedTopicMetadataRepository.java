package com.streamlite.broker.topic.repository;

import com.streamlite.broker.topic.model.DeletedTopicMetadata;
import com.streamlite.broker.topic.model.TopicMetadata;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Access to soft-deleted {@code compact} topics in {@code deleted_topic_metadata}.
 *
 * Lookups are by topic name only, across all users.
 */
@Repository
public interface DeletedTopicMetadataRepository extends JpaRepository<DeletedTopicMetadata, UUID> {

    /**
     * Finds the soft-deleted entry for a topic name, for any user. Expects at most one row; Spring Data
     * throws if several match.
     */
    @Query("select t from DeletedTopicMetadata t where t.topicName = :topicName")
    Optional<DeletedTopicMetadata> findOneByTopicName(@Param("topicName") String topicName);

    /** Returns every soft-deleted entry for a topic name, for any user. */
    @Query("select t from DeletedTopicMetadata t where t.topicName = :topicName")
    List<DeletedTopicMetadata> findByTopicName(@Param("topicName") String topicName);

}
