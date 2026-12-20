package com.streamlite.broker.consumer.service;

import com.streamlite.broker.topic.model.TopicType;
import com.streamlite.broker.consumer.dto.ConsumerReadTarget;
import com.streamlite.broker.consumer.dto.ConsumerResponseDto;
import com.streamlite.broker.consumer.dto.PartitionSpecDto;
import com.streamlite.broker.consumer.exception.ConsumerConflictException;
import com.streamlite.broker.consumer.exception.ConsumerNotFoundException;
import com.streamlite.broker.consumer.model.ConsumerMetadata;
import com.streamlite.broker.consumer.repository.ConsumerMetadataRepository;
import com.streamlite.broker.partition.PartitionTables;
import com.streamlite.broker.partition.dto.PartitionMessageDto;
import com.streamlite.broker.partition.reading.*;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.topic.repository.TopicMetadataRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.OffsetDateTime;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Consumer group bookkeeping backed by the {@code consumer_metadata} table: group CRUD, offset
 * commits and reading the next batch of messages for a partition.
 *
 * Each method resolves tenant and topic by name inside its own queries, so a call costs one or two
 * round trips. The REST-facing methods report a missing tenant or topic as {@link TopicNotFoundException};
 * the gRPC-facing ones resolve everything in one query and report any missing part as
 * {@link ConsumerNotFoundException}.
 */
@Slf4j
@Service
public class ConsumerService {

    /** The consumers' read-only client ({@code consumerTemplate}); only {@link #fetchMessages} uses it. */
    private final JdbcTemplate jdbcTemplate;
    private final TopicMetadataRepository topicMetadataRepository;
    private final ConsumerMetadataRepository consumerMetadataRepository;

    public ConsumerService(@Qualifier("consumerTemplate") JdbcTemplate jdbcTemplate, TopicMetadataRepository topicMetadataRepository, ConsumerMetadataRepository consumerMetadataRepository) {
        this.jdbcTemplate = jdbcTemplate;
        this.topicMetadataRepository = topicMetadataRepository;
        this.consumerMetadataRepository = consumerMetadataRepository;
    }


    /**
     * Creates a consumer group by inserting one row per topic partition, each at offset 0, so the
     * group starts from the beginning of every partition.
     *
     * @throws ConsumerConflictException if the group already exists on the topic
     */
    public void add(String tenantId, String topicName, String consumerName) {

        TopicMetadata topic = topic(tenantId, topicName);
        if(consumerMetadataRepository.existsByTopicIdAndName(topic.getId(), consumerName))
            throw new ConsumerConflictException("Consumer " + consumerName + " already exists!");

        List<ConsumerMetadata> consumerMetadataList = new ArrayList<>();
        for(int partition=0; partition<topic.getPartitions(); ++partition) {
            consumerMetadataList.add(
                    ConsumerMetadata.builder()
                    .topicId(topic.getId())
                    .userId(topic.getUserId())
                    .name(consumerName)
                    .partitionId(partition)
                    .partitionOffset(0L)
                    .build()
            );
        }

        consumerMetadataRepository.saveAll(consumerMetadataList);
    }

    /**
     * Deletes every partition row of a consumer group in one statement, discarding its committed offsets.
     *
     * @throws ConsumerNotFoundException if the group does not exist
     */
    public void delete(String tenantId, String topicName, String consumerName) {

        TopicMetadata topic = topic(tenantId, topicName);
        if(consumerMetadataRepository.deleteByTopicIdAndName(topic.getId(), consumerName) == 0)
            throw new ConsumerNotFoundException("Consumer " + consumerName + " does not exist!");
    }

    /**
     * Returns a consumer group with its committed offset per partition.
     *
     * @throws ConsumerNotFoundException if the group does not exist
     */
    public ConsumerResponseDto get(String tenantId, String topicName, String consumerName) {

        TopicMetadata topic = topic(tenantId, topicName);
        List<ConsumerMetadata> consumerMetadataList = consumerMetadataRepository.findByTopicIdAndName(topic.getId(), consumerName);
        if(consumerMetadataList.isEmpty())
            throw new ConsumerNotFoundException("Consumer " + consumerName + " does not exist!");

        return toResponse(consumerName, topicName, consumerMetadataList);
    }

    /** Returns every consumer group on the topic, grouped by name, with committed offsets per partition. Order is unspecified. */
    public List<ConsumerResponseDto> list(String tenantId, String topicName) {

        TopicMetadata topic = topic(tenantId, topicName);
        return consumerMetadataRepository.findByTopicId(topic.getId()).stream()
                .collect(Collectors.groupingBy(ConsumerMetadata::getName))
                .entrySet().stream()
                .map(e -> toResponse(e.getKey(), topicName, e.getValue()))
                .toList();
    }

    /**
     * Checks that the tenant, topic and consumer group exist before a gRPC client may join, refresh or leave.
     *
     * @return the group's partition rows, one per topic partition
     * @throws ConsumerNotFoundException if the tenant, the topic or the group does not exist (one query
     *                                   resolves all three, so the error does not say which is missing)
     */
    public List<ConsumerMetadata> validateListener(String tenantId, String topicName, String consumerName) {

        List<ConsumerMetadata> consumerMetadataList = consumerMetadataRepository.findByTenantIdAndTopicNameAndName(tenantId, topicName, consumerName);
        if(consumerMetadataList.isEmpty())
            throw new ConsumerNotFoundException(
                    "Consumer " + consumerName + " on topic " + topicName + " for user " + tenantId + " does not exist!");

        return consumerMetadataList;
    }

    /**
     * Commits an acknowledged offset for one partition and records {@code session} as its current owner,
     * in a single UPDATE.
     *
     * The stored offset never moves backwards: the larger of the stored and given offset is kept.
     *
     * @param offset last processed offset; later reads start strictly after it
     * @param session session id written to {@code leader_broker}
     * @throws ConsumerNotFoundException if the tenant, the topic, the group or its row for the partition
     *                                   does not exist (one query resolves all of them, so the error does
     *                                   not say which is missing)
     */
    public void updatePartitionOffset(
            String tenantId,
            String topicName,
            String consumerName,
            Integer partition,
            Long offset,
            OffsetDateTime now,
            String session) {

        if(consumerMetadataRepository.commitOffset(tenantId, topicName, consumerName, partition, offset, now, session) == 0)
            throw partitionNotFound(tenantId, topicName, consumerName, partition);
    }

    /**
     * Commits a final offset for a partition and releases it, but only if {@code session} is still
     * recorded as the partition's owner; otherwise does nothing.
     *
     * Used when an ack names a partition other than the one the session is now assigned to, so a stale
     * owner can flush its progress without overwriting a newer owner's state. One conditional UPDATE; only
     * when it changes nothing does a second query check whether the row exists at all.
     *
     * @throws ConsumerNotFoundException if the tenant, the topic, the group or its row for the partition
     *                                   does not exist (one query resolves all of them, so the error does
     *                                   not say which is missing)
     */
    public void verifyAndUpdatePartition(
            String tenantId,
            String topicName,
            String consumerName,
            Integer partition,
            Long offset,
            OffsetDateTime now,
            String session) {

        if(consumerMetadataRepository.commitAndReleaseIfOwner(tenantId, topicName, consumerName, partition, offset, now, session) == 0
                && !consumerMetadataRepository.existsByTenantIdAndTopicNameAndNameAndPartitionId(tenantId, topicName, consumerName, partition))
            throw partitionNotFound(tenantId, topicName, consumerName, partition);
    }

    /**
     * Reads the next batch (up to {@code limit}) of messages after the group's committed offset on a partition.
     *
     * One query resolves the tenant, topic and committed offset, then one reads the partition table.
     * This does not advance the offset, so the same messages are returned until they are acknowledged.
     * Only {@code classic} topics are readable; other topic types yield an empty list.
     *
     * @param limit most messages to return: the session's batch size
     * @throws ConsumerNotFoundException if the tenant, the topic, the group or its row for the partition
     *                                   does not exist (one query resolves all of them, so the error does
     *                                   not say which is missing)
     */
    public List<PartitionMessageDto> fetchMessages(
            String tenantId,
            String topicName,
            String consumerName,
            Integer partition,
            int limit) {

        ConsumerReadTarget target = consumerMetadataRepository.findReadTarget(tenantId, topicName, consumerName, partition)
                .orElseThrow(() -> partitionNotFound(tenantId, topicName, consumerName, partition));

        String tablePrefix = PartitionTables.prefix(target.userId(), topicName);
        BasePartitionReader partitionReader = new NullPartitionReader();
        if(target.type() == TopicType.CLASSIC)
            partitionReader = new ClassicPartitionReader(tablePrefix, partition, target.offset(), limit);
//        else if(target.type() == TopicType.DISTINCT)
//            partitionReader = new DistinctPartitionReader(topicName, partition, target.offset(), limit);
//        else if(target.type() == TopicType.PRIORITY)
//            partitionReader = new PriorityPartitionReader(topicName, partition, target.offset(), limit);

        return partitionReader.read(jdbcTemplate);
    }

    /**
     * Looks up a tenant's topic in one query. A missing tenant is reported as a missing topic: REST callers
     * are already authenticated as the tenant, so in practice only the topic can be missing.
     *
     * @throws TopicNotFoundException if the tenant or the topic does not exist
     */
    private TopicMetadata topic(String tenantId, String topicName) {
        return topicMetadataRepository.findByTenantIdAndTopicName(tenantId, topicName)
                .orElseThrow(() -> new TopicNotFoundException("Topic " + topicName + " does not exist!"));
    }

    private static ConsumerNotFoundException partitionNotFound(String tenantId, String topicName, String consumerName, Integer partition) {
        return new ConsumerNotFoundException(
                "Consumer " + consumerName + " on topic " + topicName + " partition " + partition + " for user " + tenantId + " does not exist!");
    }

    private static ConsumerResponseDto toResponse(String consumerName, String topicName, List<ConsumerMetadata> rows) {
        ConsumerResponseDto consumerResponseDto = new ConsumerResponseDto();
        consumerResponseDto.setName(consumerName);
        consumerResponseDto.setTopic(topicName);
        consumerResponseDto.setPartitionSpec(new ArrayList<>());
        for (ConsumerMetadata consumerMetadata: rows) {
            PartitionSpecDto partitionSpecDto = new PartitionSpecDto();
            partitionSpecDto.setId(consumerMetadata.getPartitionId());
            partitionSpecDto.setOffset(consumerMetadata.getPartitionOffset());
            partitionSpecDto.setCreatedAt(consumerMetadata.getCreatedAt());
            partitionSpecDto.setUpdatedAt(consumerMetadata.getUpdatedAt());
            consumerResponseDto.getPartitionSpec().add(partitionSpecDto);
        }
        return consumerResponseDto;
    }
}
