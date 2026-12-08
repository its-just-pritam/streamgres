package com.streamlite.broker.topic.service;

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
import com.streamlite.broker.user.model.TopicUser;
import com.streamlite.broker.user.repository.TopicUserRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Creates, looks up and deletes topics.
 *
 * A topic is a {@code topic_metadata} row plus one TimescaleDB hypertable per partition, named
 * {@code <topicName>_partition_<n>}. Metadata goes through JPA and the tables through the datastore
 * {@link JdbcTemplate}, and no transaction spans the two; each operation instead undoes its first step
 * when the second fails, on a best-effort basis.
 */
@Slf4j
@Service
public class TopicManagerService {

    private final JdbcTemplate datastoreTemplate;
    private final List<String> reservedTables;
    private final TopicMetadataRepository topicMetadataRepository;
    private final DeletedTopicMetadataRepository deletedTopicMetadataRepository;
    private final TopicUserRepository topicUserRepository;

    public TopicManagerService(
            @Autowired
            @Qualifier("datastoreTemplate")
            JdbcTemplate datastoreTemplate,
            @Autowired
            TopicMetadataRepository topicMetadataRepository,
            @Autowired
            DeletedTopicMetadataRepository deletedTopicMetadataRepository,
            @Autowired
            TopicUserRepository topicUserRepository) {
        this.datastoreTemplate = datastoreTemplate;
        this.topicMetadataRepository = topicMetadataRepository;
        this.deletedTopicMetadataRepository = deletedTopicMetadataRepository;
        this.topicUserRepository = topicUserRepository;
        this.reservedTables = List.of("partitions_metadata", "topic_metadata");
    }

    /**
     * Creates the partition tables, then the metadata row. If saving the metadata fails, the tables are
     * dropped again according to the cleanup policy.
     *
     * @param topicRequest an already {@link TopicRequest#sanitize() sanitized} request
     * @throws TopicInvalidException if the name has characters other than letters, digits and underscores
     * @throws UserNotFoundException if no user has this tenant id
     * @throws TopicConflictException if the user already has this topic, or any user has a soft-deleted
     *         topic with this name
     * @throws TopicGenericException if creating the tables or the metadata fails
     */
    public void createTopic(String topicName, TopicRequest topicRequest, String tenantId) {

        if (!topicName.matches("[a-zA-Z0-9_]+"))
            throw new TopicInvalidException("Invalid topic name: " + topicName);

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        if(topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName).isPresent())
            throw new TopicConflictException("Topic " + topicName + " already exists!");
        if(deletedTopicMetadataRepository.findOneByTopicName(topicName).isPresent())
            throw new TopicConflictException("Topic " + topicName + " is soft-deleted. Please try another name!");

        try {
            createPhysicalPartitions(topicName, topicRequest.getPartitions(), topicRequest.getRetentionHours(), topicRequest.getType());
        } catch (Exception e) {
            throw new TopicGenericException(e.getMessage());
        }

        try {
            createTopicMetadata(topicName, topicRequest, topicUser.get().getId());
        } catch (Exception e) {
            log.error("[{}][{}]: Failed to create topic metadata for topicName: {}",
                    this.getClass().getSimpleName(), "createPhysicalTopic", topicName, e);
            deletePhysicalPartitions(topicName, topicRequest.getPartitions(), topicRequest.getCleanupPolicy());
            throw new TopicGenericException(e.getMessage());
        }
    }

    /**
     * Builds the partition hypertables for the topic type. Unknown types build nothing. A builder that
     * fails part-way drops the partitions it already made before rethrowing.
     */
    private void createPhysicalPartitions(String topicName, Integer count, Integer retention, String type) {
        BasePartitionBuilder partitionBuilder;

        if(Objects.equals(type, "classic"))
            partitionBuilder = new ClassicPartitionBuilder(topicName, count, retention);
//        else if(Objects.equals(type, "distinct"))
//            partitionBuilder = new DistinctPartitionBuilder(topicName, count, retention);
//        else if(Objects.equals(type, "priority"))
//            partitionBuilder = new PriorityPartitionBuilder(topicName, count, retention);
        else
            partitionBuilder = new NullPartitionBuilder();

        partitionBuilder.build(datastoreTemplate);
    }

    /**
     * Saves a new metadata row for the topic. The request's retention is not copied, so the row keeps
     * the entity default of 168 hours.
     */
    private void createTopicMetadata(String topicName, TopicRequest topicRequest, UUID userId) {

        TopicMetadata topicMetadata = TopicMetadata.builder()
                .createdAt(OffsetDateTime.now())
                .partitions(topicRequest.getPartitions())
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

        topicMetadataRepository.save(topicMetadata);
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

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        try {
            deleteTopicMetadata(topicMetadata.get());
        } catch (Exception e) {
            throw new TopicGenericException(e.getMessage());
        }

        try {
            deletePhysicalPartitions(topicName, topicMetadata.get().getPartitions(), topicMetadata.get().getCleanupPolicy());
        } catch (Exception e) {
            log.error("[{}][{}]: Failed to delete physical topic for topicName: {}",
                    this.getClass().getSimpleName(), "createPhysicalTopic", topicName, e);
            createTopicMetadata(topicName, topicMetadata.get().buildRequest(), topicUser.get().getId());
            throw new TopicGenericException(e.getMessage());
        }

    }

    /**
     * Deletes a topic without keeping any metadata.
     *
     * For a live topic, the metadata row is deleted and the physical cleanup follows its cleanup policy,
     * so a {@code compact} topic's tables are kept. Without a live topic, all soft-deleted entries with this
     * name (of any user) are removed and their partition tables dropped, using the largest partition count
     * among them. Nothing is restored if dropping the tables fails.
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

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        int partitions = 0;
        String cleanupPolicy;

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isPresent()) {
            partitions = topicMetadata.get().getPartitions();
            cleanupPolicy = topicMetadata.get().getCleanupPolicy();

            try {
                topicMetadataRepository.deleteById(topicMetadata.get().getId());
            } catch (Exception e) {
                throw new TopicGenericException(e.getMessage());
            }
        } else {
            List<DeletedTopicMetadata> deletedTopicMetadataList = deletedTopicMetadataRepository.findByTopicName(topicName);
            if(deletedTopicMetadataList.isEmpty())
                throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

            cleanupPolicy = "delete";
            try {
                for (DeletedTopicMetadata deletedTopicMetadata: deletedTopicMetadataList) {
                    partitions = Math.max(partitions, deletedTopicMetadata.getPartitions());
                    deletedTopicMetadataRepository.deleteById(deletedTopicMetadata.getId());
                }
            } catch (Exception e) {
                throw new TopicGenericException(e.getMessage());
            }
        }

        try {
            deletePhysicalPartitions(topicName, partitions, cleanupPolicy);
        } catch (Exception e) {
            log.error("[{}][{}]: Failed to delete physical topic for topicName: {}",
                    this.getClass().getSimpleName(), "createPhysicalTopic", topicName, e);
            throw new TopicGenericException(e.getMessage());
        }

    }

    /**
     * Removes the metadata row. A {@code compact} topic is first copied to {@code deleted_topic_metadata};
     * a topic with any other policy than {@code delete} or {@code compact} is left untouched.
     */
    private void deleteTopicMetadata(TopicMetadata topicMetadata) {
        if(Objects.equals(topicMetadata.getCleanupPolicy(), "delete"))
            topicMetadataRepository.deleteById(topicMetadata.getId());
        else if(Objects.equals(topicMetadata.getCleanupPolicy(), "compact")) {
            deletedTopicMetadataRepository.save(topicMetadata.buildDeletedTopicMetadata());
            topicMetadataRepository.deleteById(topicMetadata.getId());
        }
    }

    /**
     * Drops what the cleanup policy says to drop for partitions {@code 0..partitions-1}: the tables for
     * {@code delete}, only the {@code _timestamp_idx} index for {@code compact}. Missing objects are ignored.
     */
    private void deletePhysicalPartitions(String topicName, Integer partitions, String cleanupPolicy) {

        if(Objects.equals(cleanupPolicy, "delete")) {
            for (int partition=0; partition<partitions; ++partition) {
                String partitionName = topicName + "_" + "partition" + "_" + partition;
                String sql = String.format("DROP TABLE IF EXISTS %s;", partitionName);
                datastoreTemplate.execute(sql);
            }
        } else if(Objects.equals(cleanupPolicy, "compact")) {
            for (int partition=0; partition<partitions; ++partition) {
                String indexName = topicName + "_" + "partition" + "_" + partition + "_timestamp_idx";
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

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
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
        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        return topicMetadataRepository.findByUserId(topicUser.get().getId());
    }
}