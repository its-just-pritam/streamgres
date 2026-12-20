package com.streamlite.broker.consumer.repository;

import com.streamlite.broker.consumer.dto.ConsumerReadTarget;
import com.streamlite.broker.consumer.model.ConsumerMetadata;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Access to {@link ConsumerMetadata} rows: one row per (tenant, topic, consumer group, partition). */
@Repository
public interface ConsumerMetadataRepository extends JpaRepository<ConsumerMetadata, UUID> {

    /** Returns every partition row of a consumer group; empty if the group does not exist. */
    @Query("select c from ConsumerMetadata c where c.topicId = :topicId and c.name = :name")
    List<ConsumerMetadata> findByTopicIdAndName(
            @Param("topicId") UUID topicId,
            @Param("name") String name
    );

    /**
     * Returns every partition row of a consumer group, resolving tenant and topic by name in the same
     * query. Empty if the tenant, the topic or the group does not exist.
     */
    @Query("""
            select c from ConsumerMetadata c, User u, TopicMetadata t
            where u.tenantId = :tenantId
              and t.userId = u.id and t.topicName = :topicName
              and c.userId = u.id and c.topicId = t.id and c.name = :name""")
    List<ConsumerMetadata> findByTenantIdAndTopicNameAndName(
            @Param("tenantId") String tenantId,
            @Param("topicName") String topicName,
            @Param("name") String name
    );

    /**
     * Resolves everything a read of the next batch needs (user id, topic type, committed offset) in one
     * query, by tenant and topic name. Empty if the tenant, topic, group or partition does not exist.
     */
    @Query("""
            select new com.streamlite.broker.consumer.dto.ConsumerReadTarget(u.id, t.type, c.partitionOffset)
            from ConsumerMetadata c, User u, TopicMetadata t
            where u.tenantId = :tenantId
              and t.userId = u.id and t.topicName = :topicName
              and c.userId = u.id and c.topicId = t.id and c.name = :name and c.partitionId = :partitionId""")
    Optional<ConsumerReadTarget> findReadTarget(
            @Param("tenantId") String tenantId,
            @Param("topicName") String topicName,
            @Param("name") String name,
            @Param("partitionId") Integer partitionId
    );

    /**
     * Commits an offset in a single UPDATE, resolving tenant and topic by name: keeps the larger of the stored
     * and given offset and records {@code session} as the partition's owner.
     *
     * @return rows updated: 1, or 0 if the tenant, topic, group or partition does not exist
     */
    @Modifying
    @Transactional
    @Query("""
            update ConsumerMetadata c
            set c.partitionOffset = case when c.partitionOffset > :offset then c.partitionOffset else :offset end,
                c.updatedAt = :now, c.leaderBroker = :session
            where c.name = :name and c.partitionId = :partitionId
              and c.topicId in (select t.id from TopicMetadata t, User u
                                where u.tenantId = :tenantId and t.userId = u.id and t.topicName = :topicName)""")
    int commitOffset(
            @Param("tenantId") String tenantId,
            @Param("topicName") String topicName,
            @Param("name") String name,
            @Param("partitionId") Integer partitionId,
            @Param("offset") Long offset,
            @Param("now") OffsetDateTime now,
            @Param("session") String session
    );

    /**
     * Like {@link #commitOffset}, but only if {@code session} still owns the partition, and releases it
     * (owner set to {@code null}).
     *
     * @return rows updated: 1, or 0 if the row does not exist or another session owns it
     */
    @Modifying
    @Transactional
    @Query("""
            update ConsumerMetadata c
            set c.partitionOffset = case when c.partitionOffset > :offset then c.partitionOffset else :offset end,
                c.updatedAt = :now, c.leaderBroker = null
            where c.name = :name and c.partitionId = :partitionId and c.leaderBroker = :session
              and c.topicId in (select t.id from TopicMetadata t, User u
                                where u.tenantId = :tenantId and t.userId = u.id and t.topicName = :topicName)""")
    int commitAndReleaseIfOwner(
            @Param("tenantId") String tenantId,
            @Param("topicName") String topicName,
            @Param("name") String name,
            @Param("partitionId") Integer partitionId,
            @Param("offset") Long offset,
            @Param("now") OffsetDateTime now,
            @Param("session") String session
    );

    /** Whether a consumer group has a row for the partition, resolving tenant and topic by name. */
    @Query("""
            select case when count(c) > 0 then true else false end from ConsumerMetadata c, User u, TopicMetadata t
            where u.tenantId = :tenantId
              and t.userId = u.id and t.topicName = :topicName
              and c.userId = u.id and c.topicId = t.id and c.name = :name and c.partitionId = :partitionId""")
    boolean existsByTenantIdAndTopicNameAndNameAndPartitionId(
            @Param("tenantId") String tenantId,
            @Param("topicName") String topicName,
            @Param("name") String name,
            @Param("partitionId") Integer partitionId
    );

    /** Whether a consumer group exists on a topic. */
    @Query("select case when count(c) > 0 then true else false end from ConsumerMetadata c where c.topicId = :topicId and c.name = :name")
    boolean existsByTopicIdAndName(@Param("topicId") UUID topicId, @Param("name") String name);

    /** Deletes every partition row of a consumer group in one statement; returns the number of rows deleted. */
    @Modifying
    @Transactional
    @Query("delete from ConsumerMetadata c where c.topicId = :topicId and c.name = :name")
    int deleteByTopicIdAndName(@Param("topicId") UUID topicId, @Param("name") String name);

    /** Returns the partition rows of every consumer group on a topic. */
    @Query("select c from ConsumerMetadata c where c.topicId = :topicId")
    List<ConsumerMetadata> findByTopicId(@Param("topicId") UUID topicId);
}
