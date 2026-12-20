package com.streamlite.broker.topic.service;

import com.streamlite.broker.topic.model.TopicType;
import com.streamlite.broker.topic.model.CleanupPolicy;
import com.streamlite.broker.partition.PartitionTables;
import com.streamlite.broker.partition.builder.*;
import com.streamlite.broker.topic.dto.TopicRequest;
import com.streamlite.broker.topic.exception.TopicConflictException;
import com.streamlite.broker.topic.exception.TopicGenericException;
import com.streamlite.broker.topic.exception.TopicInvalidException;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.model.DeletedTopicMetadata;
import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.topic.repository.DeletedTopicMetadataRepository;
import com.streamlite.broker.topic.repository.TopicMetadataRepository;
import com.streamlite.broker.user.exception.UserNotFoundException;
import com.streamlite.broker.user.model.User;
import com.streamlite.broker.user.repository.UserRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Creates, looks up and deletes topics.
 *
 * A topic is a {@code topic_metadata} row plus one TimescaleDB hypertable per partition, named
 * {@code <topicName>_partition_<n>} in the owning tenant's own schema ({@link PartitionTables}), so
 * tenants can reuse each other's topic names. Metadata goes through JPA and the tables through the datastore
 * {@link JdbcTemplate}, both on the main pool. Creating a topic runs in one transaction that covers
 * both. Deleting does not: it undoes its first step when the second fails, on a best-effort basis.
 */
@Slf4j
@Service
public class TopicManagerService {

    private final JdbcTemplate datastoreTemplate;
    private final List<String> reservedTables;
    private final TopicMetadataRepository topicMetadataRepository;
    private final DeletedTopicMetadataRepository deletedTopicMetadataRepository;
    private final UserRepository userRepository;

    public TopicManagerService(
            @Autowired
            @Qualifier("datastoreTemplate")
            JdbcTemplate datastoreTemplate,
            @Autowired
            TopicMetadataRepository topicMetadataRepository,
            @Autowired
            DeletedTopicMetadataRepository deletedTopicMetadataRepository,
            @Autowired
            UserRepository userRepository) {
        this.datastoreTemplate = datastoreTemplate;
        this.topicMetadataRepository = topicMetadataRepository;
        this.deletedTopicMetadataRepository = deletedTopicMetadataRepository;
        this.userRepository = userRepository;
        this.reservedTables = List.of("partitions_metadata", "topic_metadata");
    }

    /**
     * Creates the tenant's schema if needed, the partition hypertables with their retention policies,
     * and the metadata row, all in one transaction: if any step fails, none of it is kept.
     *
     * @param topicRequest an already {@link TopicRequest#sanitize() sanitized} request
     * @throws TopicInvalidException if the name has characters other than letters, digits and underscores
     * @throws UserNotFoundException if no user has this tenant id
     * @throws TopicConflictException if the user already has this topic, live or soft-deleted
     * @throws TopicGenericException if creating the tables or the metadata fails
     */
    @Transactional
    public void createTopic(String topicName, TopicRequest topicRequest, String tenantId) {

        if (!topicName.matches("[a-zA-Z0-9_]+"))
            throw new TopicInvalidException("Invalid topic name: " + topicName);

        Optional<User> user = userRepository.findByTenantId(tenantId);
        if(user.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        if(topicMetadataRepository.findByUserIdAndTopicName(user.get().getId(), topicName).isPresent())
            throw new TopicConflictException("Topic " + topicName + " already exists!");
        if(!deletedTopicMetadataRepository.findByUserIdAndTopicName(user.get().getId(), topicName).isEmpty())
            throw new TopicConflictException("Topic " + topicName + " is soft-deleted. Please try another name!");

        String tablePrefix = PartitionTables.prefix(user.get().getId(), topicName);
        try {
            datastoreTemplate.execute("CREATE SCHEMA IF NOT EXISTS " + PartitionTables.schema(user.get().getId()));
            createPhysicalPartitions(tablePrefix, topicRequest.getPartitions(), topicRequest.getRetentionHours(), topicRequest.getType());
            createTopicMetadata(topicName, topicRequest, user.get().getId());
        } catch (Exception e) {
            // Rethrown as a runtime exception, so the transaction rolls back the schema, tables and metadata
            log.error("[{}][{}]: Failed to create topic {}", this.getClass().getSimpleName(), "createTopic", topicName, e);
            throw new TopicGenericException("Could not create topic " + topicName + ". See the broker logs.", e);
        }
    }

    /**
     * Builds the partition hypertables for the topic type, in the caller's transaction. Unknown types
     * build nothing.
     *
     * @param tablePrefix schema-qualified topic name ({@link PartitionTables#prefix})
     */
    private void createPhysicalPartitions(String tablePrefix, Integer count, Integer retention, TopicType type) {
        BasePartitionBuilder partitionBuilder;

        if(type == TopicType.CLASSIC)
            partitionBuilder = new ClassicPartitionBuilder(tablePrefix, count, retention);
//        else if(type == TopicType.DISTINCT)
//            partitionBuilder = new DistinctPartitionBuilder(topicName, count, retention);
//        else if(type == TopicType.PRIORITY)
//            partitionBuilder = new PriorityPartitionBuilder(topicName, count, retention);
        else
            partitionBuilder = new NullPartitionBuilder();

        partitionBuilder.build(datastoreTemplate);
    }

    /**
     * Saves a new metadata row for the topic and flushes it, so a constraint violation surfaces here,
     * inside the creating transaction, rather than at commit.
     */
    private void createTopicMetadata(String topicName, TopicRequest topicRequest, UUID userId) {

        TopicMetadata topicMetadata = TopicMetadata.builder()
                .createdAt(OffsetDateTime.now())
                .partitions(topicRequest.getPartitions())
                .retentionHours(topicRequest.getRetentionHours())
                .updatedAt(OffsetDateTime.now())
                .cleanupPolicy(topicRequest.getCleanupPolicy())
                .description(topicRequest.getDescription())
                .topicName(topicName)
                .environment(topicRequest.getEnvironment())
                .userId(userId)
                .type(topicRequest.getType())
                .tags(topicRequest.getTags().toArray(new String[0]))
                .ownerTeam(topicRequest.getOwnerTeam())
                .replicationFactor(topicRequest.getReplicationFactor())
                .schemaType(topicRequest.getSchemaType())
                .schemaDefinition(topicRequest.getSchemaDefinition())
                .build();

        topicMetadataRepository.saveAndFlush(topicMetadata);
    }

    /**
     * Soft-deletes a topic according to its cleanup policy.
     *
     * The metadata is removed first ({@code compact} topics are copied to {@code deleted_topic_metadata}),
     * then the physical cleanup runs: {@code delete} drops every partition table, {@code compact} only
     * drops the timestamp index and keeps the data. If the physical step fails, the metadata row is
     * recreated with a new id.
     *
     * @throws TopicInvalidException if the name is invalid or reserved
     * @throws UserNotFoundException if no user has this tenant id
     * @throws TopicNotFoundException if the user has no live topic with this name
     * @throws TopicGenericException if removing metadata or partition tables fails
     */
    public void deleteTopic(String topicName, String tenantId) {
        if (!topicName.matches("[a-zA-Z0-9_]+") || reservedTables.contains(topicName)) {
            throw new TopicInvalidException("Invalid table name: " + topicName);
        }

        Optional<User> user = userRepository.findByTenantId(tenantId);
        if(user.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(user.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        try {
            deleteTopicMetadata(topicMetadata.get());
        } catch (Exception e) {
            log.error("[{}]: Failed to delete topic {}", this.getClass().getSimpleName(), topicName, e);
            throw new TopicGenericException("Could not delete topic " + topicName + ". See the broker logs.", e);
        }

        try {
            deletePhysicalPartitions(PartitionTables.prefix(user.get().getId(), topicName),
                    topicMetadata.get().getPartitions(), topicMetadata.get().getCleanupPolicy());
        } catch (Exception e) {
            createTopicMetadata(topicName, topicMetadata.get().buildRequest(), user.get().getId());
            log.error("[{}]: Failed to delete topic {}", this.getClass().getSimpleName(), topicName, e);
            throw new TopicGenericException("Could not delete topic " + topicName + ". See the broker logs.", e);
        }

    }

    /**
     * Deletes a topic without keeping any metadata.
     *
     * For a live topic, the metadata row is deleted and the physical cleanup follows its cleanup policy,
     * so a {@code compact} topic's tables are kept. Without a live topic, the user's soft-deleted entries with
     * this name are removed and their partition tables dropped, using the largest partition count among them.
     * Other users' topics are never touched. Nothing is restored if dropping the tables fails.
     *
     * @throws TopicInvalidException if the name is invalid or reserved
     * @throws UserNotFoundException if no user has this tenant id
     * @throws TopicNotFoundException if there is neither a live nor a soft-deleted topic with this name
     * @throws TopicGenericException if removing metadata or partition tables fails
     */
    public void hardDeleteTopic(String topicName, String tenantId) {
        if (!topicName.matches("[a-zA-Z0-9_]+") || reservedTables.contains(topicName)) {
            throw new TopicInvalidException("Invalid table name: " + topicName);
        }

        Optional<User> user = userRepository.findByTenantId(tenantId);
        if(user.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        int partitions = 0;
        CleanupPolicy cleanupPolicy;

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(user.get().getId(), topicName);
        if(topicMetadata.isPresent()) {
            partitions = topicMetadata.get().getPartitions();
            cleanupPolicy = topicMetadata.get().getCleanupPolicy();

            try {
                topicMetadataRepository.deleteById(topicMetadata.get().getId());
            } catch (Exception e) {
                log.error("[{}]: Failed to delete topic {}", this.getClass().getSimpleName(), topicName, e);
            throw new TopicGenericException("Could not delete topic " + topicName + ". See the broker logs.", e);
            }
        } else {
            List<DeletedTopicMetadata> deletedTopicMetadataList =
                    deletedTopicMetadataRepository.findByUserIdAndTopicName(user.get().getId(), topicName);
            if(deletedTopicMetadataList.isEmpty())
                throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

            cleanupPolicy = CleanupPolicy.DELETE;
            try {
                for (DeletedTopicMetadata deletedTopicMetadata: deletedTopicMetadataList) {
                    partitions = Math.max(partitions, deletedTopicMetadata.getPartitions());
                    deletedTopicMetadataRepository.deleteById(deletedTopicMetadata.getId());
                }
            } catch (Exception e) {
                log.error("[{}]: Failed to delete topic {}", this.getClass().getSimpleName(), topicName, e);
            throw new TopicGenericException("Could not delete topic " + topicName + ". See the broker logs.", e);
            }
        }

        try {
            deletePhysicalPartitions(PartitionTables.prefix(user.get().getId(), topicName), partitions, cleanupPolicy);
        } catch (Exception e) {
            log.error("[{}]: Failed to delete topic {}", this.getClass().getSimpleName(), topicName, e);
            throw new TopicGenericException("Could not delete topic " + topicName + ". See the broker logs.", e);
        }

    }

    /**
     * Removes the metadata row. A {@code compact} topic is first copied to {@code deleted_topic_metadata};
     * a topic with any other policy than {@code delete} or {@code compact} is left untouched.
     */
    private void deleteTopicMetadata(TopicMetadata topicMetadata) {
        if(topicMetadata.getCleanupPolicy() == CleanupPolicy.DELETE)
            topicMetadataRepository.deleteById(topicMetadata.getId());
        else if(topicMetadata.getCleanupPolicy() == CleanupPolicy.COMPACT) {
            deletedTopicMetadataRepository.save(topicMetadata.buildDeletedTopicMetadata());
            topicMetadataRepository.deleteById(topicMetadata.getId());
        }
    }

    /**
     * Drops what the cleanup policy says to drop for partitions {@code 0..partitions-1}: the tables for
     * {@code delete}, only the {@code _timestamp_idx} index for {@code compact}. Missing objects are ignored.
     *
     * @param tablePrefix schema-qualified topic name ({@link PartitionTables#prefix}); never a bare name,
     *                    so only the owning tenant's tables can be dropped
     */
    private void deletePhysicalPartitions(String tablePrefix, Integer partitions, CleanupPolicy cleanupPolicy) {

        if(cleanupPolicy == CleanupPolicy.DELETE) {
            for (int partition=0; partition<partitions; ++partition) {
                String partitionName = tablePrefix + "_" + "partition" + "_" + partition;
                String sql = String.format("DROP TABLE IF EXISTS %s;", partitionName);
                datastoreTemplate.execute(sql);
            }
        } else if(cleanupPolicy == CleanupPolicy.COMPACT) {
            for (int partition=0; partition<partitions; ++partition) {
                String indexName = tablePrefix + "_" + "partition" + "_" + partition + "_timestamp_idx";
                String sql = String.format("DROP INDEX IF EXISTS %s;", indexName);
                datastoreTemplate.execute(sql);
            }
        }
    }

    /**
     * Returns a user's live topic.
     *
     * @throws UserNotFoundException if no user has this tenant id
     * @throws TopicNotFoundException if the user has no live topic with this name
     */
    public TopicMetadata getTopic(String topicName, String tenantId) {

        Optional<User> user = userRepository.findByTenantId(tenantId);
        if(user.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(user.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        return topicMetadata.get();
    }

    /**
     * Returns the user's live topics; soft-deleted topics are not included.
     *
     * @throws UserNotFoundException if no user has this tenant id
     */
    public List<TopicMetadata> listTopics(String tenantId) {
        Optional<User> user = userRepository.findByTenantId(tenantId);
        if(user.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        return topicMetadataRepository.findByUserId(user.get().getId());
    }
}