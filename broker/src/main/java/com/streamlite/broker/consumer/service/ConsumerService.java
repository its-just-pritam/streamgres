package com.streamlite.broker.consumer.service;

import com.streamlite.broker.topic.model.TopicType;
import com.streamlite.broker.consumer.dto.ConsumerResponseDto;
import com.streamlite.broker.consumer.dto.PartitionSpecDto;
import com.streamlite.broker.consumer.exception.ConsumerConflictException;
import com.streamlite.broker.consumer.exception.ConsumerNotFoundException;
import com.streamlite.broker.consumer.model.ConsumerMetadata;
import com.streamlite.broker.consumer.repository.ConsumerMetadataRepository;
import com.streamlite.broker.partition.dto.PartitionMessageDto;
import com.streamlite.broker.partition.reading.*;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.topic.repository.TopicMetadataRepository;
import com.streamlite.broker.user.exception.UserNotFoundException;
import com.streamlite.broker.user.model.TopicUser;
import com.streamlite.broker.user.repository.TopicUserRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.OffsetDateTime;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Consumer group bookkeeping backed by the {@code consumer_metadata} table: group CRUD, offset
 * commits and reading the next batch of messages for a partition.
 *
 * Every method first resolves the tenant and topic and fails with {@link UserNotFoundException} or
 * {@link TopicNotFoundException} if either is missing.
 */
@Slf4j
@Service
public class ConsumerService {

    private final JdbcTemplate jdbcTemplate;
    private final TopicUserRepository topicUserRepository;
    private final TopicMetadataRepository topicMetadataRepository;
    private final ConsumerMetadataRepository consumerMetadataRepository;

    public ConsumerService(JdbcTemplate jdbcTemplate, TopicUserRepository topicUserRepository, TopicMetadataRepository topicMetadataRepository, ConsumerMetadataRepository consumerMetadataRepository) {
        this.jdbcTemplate = jdbcTemplate;
        this.topicUserRepository = topicUserRepository;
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

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        List<ConsumerMetadata> consumerMetadataList = consumerMetadataRepository.findByUserIdAndTopicIdAndName(
                topicUser.get().getId(), topicMetadata.get().getId(), consumerName);
        if(!consumerMetadataList.isEmpty())
            throw new ConsumerConflictException("Consumer " + consumerName + " already exists!");

        for(int partition=0; partition<topicMetadata.get().getPartitions(); ++partition) {
            consumerMetadataList.add(
                    ConsumerMetadata.builder()
                    .topicId(topicMetadata.get().getId())
                    .userId(topicUser.get().getId())
                    .name(consumerName)
                    .partitionId(partition)
                    .partitionOffset(0L)
                    .build()
            );
        }

        consumerMetadataRepository.saveAll(consumerMetadataList);
    }

    /**
     * Deletes every partition row of a consumer group, discarding its committed offsets.
     *
     * @throws ConsumerNotFoundException if the group does not exist
     */
    public void delete(String tenantId, String topicName, String consumerName) {

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        List<ConsumerMetadata> consumerMetadataList = consumerMetadataRepository.findByUserIdAndTopicIdAndName(
                topicUser.get().getId(), topicMetadata.get().getId(), consumerName);
        if(consumerMetadataList.isEmpty())
            throw new ConsumerNotFoundException("Consumer " + consumerName + " does not exist!");

        List<UUID> consumerIds = consumerMetadataList.stream().map(ConsumerMetadata::getId).toList();
        consumerMetadataRepository.deleteAllById(consumerIds);

    }

    /**
     * Returns a consumer group with its committed offset per partition.
     *
     * @throws ConsumerNotFoundException if the group does not exist
     */
    public ConsumerResponseDto get(String tenantId, String topicName, String consumerName) {

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        List<ConsumerMetadata> consumerMetadataList = consumerMetadataRepository.findByUserIdAndTopicIdAndName(
                topicUser.get().getId(), topicMetadata.get().getId(), consumerName);
        if(consumerMetadataList.isEmpty())
            throw new ConsumerNotFoundException("Consumer " + consumerName + " does not exist!");

        ConsumerResponseDto consumerResponseDto = new ConsumerResponseDto();
        consumerResponseDto.setName(consumerName);
        consumerResponseDto.setTopic(topicName);
        consumerResponseDto.setPartitionSpec(new ArrayList<>());

        for (ConsumerMetadata consumerMetadata: consumerMetadataList) {
            PartitionSpecDto partitionSpecDto = new PartitionSpecDto();
            partitionSpecDto.setId(consumerMetadata.getPartitionId());
            partitionSpecDto.setOffset(consumerMetadata.getPartitionOffset());
            partitionSpecDto.setCreatedAt(consumerMetadata.getCreatedAt());
            partitionSpecDto.setUpdatedAt(consumerMetadata.getUpdatedAt());
            consumerResponseDto.getPartitionSpec().add(partitionSpecDto);
        }

        return consumerResponseDto;
    }

    /** Returns every consumer group on the topic, grouped by name, with committed offsets per partition. Order is unspecified. */
    public List<ConsumerResponseDto> list(String tenantId, String topicName) {

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        List<ConsumerMetadata> consumerMetadataList = consumerMetadataRepository.findByUserIdAndTopicId(
                topicUser.get().getId(), topicMetadata.get().getId());

        Map<String, List<ConsumerMetadata>> consumerMap = consumerMetadataList.stream()
                .collect(Collectors.groupingBy(ConsumerMetadata::getName));

        List<ConsumerResponseDto> consumerResponseDtoList = new ArrayList<>();
        for (String consumerName: consumerMap.keySet()) {
            ConsumerResponseDto consumerResponseDto = new ConsumerResponseDto();
            consumerResponseDto.setName(consumerName);
            consumerResponseDto.setTopic(topicName);
            consumerResponseDto.setPartitionSpec(new ArrayList<>());

            for (ConsumerMetadata consumerMetadata: consumerMap.get(consumerName)) {
                PartitionSpecDto partitionSpecDto = new PartitionSpecDto();
                partitionSpecDto.setId(consumerMetadata.getPartitionId());
                partitionSpecDto.setOffset(consumerMetadata.getPartitionOffset());
                partitionSpecDto.setCreatedAt(consumerMetadata.getCreatedAt());
                partitionSpecDto.setUpdatedAt(consumerMetadata.getUpdatedAt());
                consumerResponseDto.getPartitionSpec().add(partitionSpecDto);
            }
            consumerResponseDtoList.add(consumerResponseDto);
        }

        return consumerResponseDtoList;
    }

    /**
     * Checks that the tenant, topic and consumer group exist before a gRPC client may join, refresh or leave.
     *
     * @return the group's partition rows, one per topic partition
     * @throws ConsumerNotFoundException if the group does not exist
     */
    public List<ConsumerMetadata> validateListener(String tenantId, String topicName, String consumerName) {

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        List<ConsumerMetadata> consumerMetadataList = consumerMetadataRepository.findByUserIdAndTopicIdAndName(
                topicUser.get().getId(), topicMetadata.get().getId(), consumerName);
        if(consumerMetadataList.isEmpty())
            throw new ConsumerNotFoundException("Consumer " + consumerName + " does not exist!");

        return consumerMetadataList;
    }

    /**
     * Commits an acknowledged offset for one partition and records {@code session} as its current owner.
     *
     * The stored offset never moves backwards: the larger of the stored and given offset is kept.
     *
     * @param offset last processed offset; later reads start strictly after it
     * @param session session id written to {@code leader_broker}
     * @throws ConsumerNotFoundException if the group has no row for the partition
     */
    public void updatePartitionOffset(
            String tenantId,
            String topicName,
            String consumerName,
            Integer partition,
            Long offset,
            OffsetDateTime now,
            String session) {

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        Optional<ConsumerMetadata> consumerMetadata = consumerMetadataRepository.findByUserIdAndTopicIdAndNameAndPartitionId(
                topicUser.get().getId(), topicMetadata.get().getId(), consumerName, partition);
        if(consumerMetadata.isEmpty())
            throw new ConsumerNotFoundException("Consumer " + consumerName + " does not exist!");

        consumerMetadata.get().setPartitionOffset(Math.max(consumerMetadata.get().getPartitionOffset(), offset));
        consumerMetadata.get().setUpdatedAt(now);
        consumerMetadata.get().setLeaderBroker(session);
        consumerMetadataRepository.save(consumerMetadata.get());

    }

    /**
     * Commits a final offset for a partition and releases it, but only if {@code session} is still
     * recorded as the partition's owner; otherwise does nothing.
     *
     * Used when an ack names a partition other than the one the session is now assigned to, so a stale
     * owner can flush its progress without overwriting a newer owner's state.
     *
     * @throws ConsumerNotFoundException if the group has no row for the partition
     */
    public void verifyAndUpdatePartition(
            String tenantId,
            String topicName,
            String consumerName,
            Integer partition,
            Long offset,
            OffsetDateTime now,
            String session) {

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        Optional<ConsumerMetadata> consumerMetadata = consumerMetadataRepository.findByUserIdAndTopicIdAndNameAndPartitionId(
                topicUser.get().getId(), topicMetadata.get().getId(), consumerName, partition);
        if(consumerMetadata.isEmpty())
            throw new ConsumerNotFoundException("Consumer " + consumerName + " does not exist!");

        if(Objects.equals(consumerMetadata.get().getLeaderBroker(), session)) {
            consumerMetadata.get().setPartitionOffset(Math.max(consumerMetadata.get().getPartitionOffset(), offset));
            consumerMetadata.get().setUpdatedAt(now);
            consumerMetadata.get().setLeaderBroker(null);
            consumerMetadataRepository.save(consumerMetadata.get());
        }

    }

    /**
     * Reads the next batch (up to 10) of messages after the group's committed offset on a partition.
     *
     * This does not advance the offset, so the same messages are returned until they are acknowledged.
     * Only {@code classic} topics are readable; other topic types yield an empty list.
     *
     * @throws ConsumerNotFoundException if the group has no row for the partition
     */
    public List<PartitionMessageDto> fetchMessages(
            String tenantId,
            String topicName,
            String consumerName,
            Integer partition) {

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(topicUser.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        Optional<ConsumerMetadata> consumerMetadata = consumerMetadataRepository.findByUserIdAndTopicIdAndNameAndPartitionId(
                topicUser.get().getId(), topicMetadata.get().getId(), consumerName, partition);
        if(consumerMetadata.isEmpty())
            throw new ConsumerNotFoundException("Consumer " + consumerName + " does not exist!");

        Long offset = consumerMetadata.get().getPartitionOffset();
        TopicType type = topicMetadata.get().getType();

        BasePartitionReader partitionReader = new NullPartitionReader();
        if(type == TopicType.CLASSIC)
            partitionReader = new ClassicPartitionReader(topicName, partition, offset, 10);
//        else if(type == TopicType.DISTINCT)
//            partitionReader = new DistinctPartitionReader(topicName, partition, offset, 10);
//        else if(type == TopicType.PRIORITY)
//            partitionReader = new PriorityPartitionReader(topicName, partition, offset, 10);

        return partitionReader.read(jdbcTemplate);
    }
}
