package com.streamlite.broker.topic.service;

import com.streamlite.broker.partition.PartitionHashGenerator;
import com.streamlite.broker.partition.dto.PartitionMessageDto;
import com.streamlite.broker.partition.PartitionTables;
import com.streamlite.broker.partition.exception.PartitionIngestionException;
import com.streamlite.broker.partition.ingestion.BasePartitionIngestion;
import com.streamlite.broker.partition.ingestion.factory.PartitionIngestionFactory;
import com.streamlite.broker.topic.dto.TopicIngestionRequest;
import com.streamlite.broker.topic.exception.TopicNotFoundException;
import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.topic.repository.TopicMetadataRepository;
import com.streamlite.broker.user.exception.UserNotFoundException;
import com.streamlite.broker.user.model.User;
import com.streamlite.broker.user.repository.UserRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.transaction.Transactional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.*;

/**
 * Writes produced messages into a topic's partition tables.
 */
@Slf4j
@Service
public class TopicIngestionService {

    private final JdbcTemplate datastoreTemplate;
    private final TopicMetadataRepository topicMetadataRepository;
    private final UserRepository userRepository;
    private final MeterRegistry meterRegistry;
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    public TopicIngestionService(
            @Autowired
            JdbcTemplate datastoreTemplate,
            @Autowired
            TopicMetadataRepository topicMetadataRepository,
            @Autowired
            UserRepository userRepository,
            @Autowired
            MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.datastoreTemplate = datastoreTemplate;
        this.topicMetadataRepository = topicMetadataRepository;
        this.userRepository = userRepository;
    }

    /**
     * Routes each message to a partition and writes the batch.
     *
     * The partition is a hash of the message key modulo the partition count, so equal keys keep their
     * order within one partition; messages without a key go to a random partition. Each partition gets
     * one batch insert. The datastore {@link JdbcTemplate} uses the same data source as JPA, so all
     * partition writes join this method's transaction and any failure rolls back the whole batch; the
     * producer gets a 500 and can resend it. There is no retry inside the transaction, because PostgreSQL
     * rejects every statement after one has failed. On success
     * the {@code streamgres.messages.ingested} counter, tagged by user and topic, grows by the batch size.
     *
     * @param topicIngestionRequestList sanitized messages
     * @throws UserNotFoundException if no user has this tenant id
     * @throws TopicNotFoundException if the user has no live topic with this name
     * @throws PartitionIngestionException if writing a partition fails
     * @throws IllegalArgumentException if headers cannot be serialized
     */
    @Transactional(rollbackOn = PartitionIngestionException.class)
    public void ingest(String tenantId, String topicName, List<TopicIngestionRequest> topicIngestionRequestList) {

        Optional<User> user = userRepository.findByTenantId(tenantId);
        if(user.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        Optional<TopicMetadata> topicMetadata = topicMetadataRepository.findByUserIdAndTopicName(user.get().getId(), topicName);
        if(topicMetadata.isEmpty())
            throw new TopicNotFoundException("Topic " + topicName + " does not exist!");

        Map<Integer, List<PartitionMessageDto>> partitionToMessageMap = new HashMap<>();
        for(TopicIngestionRequest topicIngestionRequest: topicIngestionRequestList) {

            int partition = PartitionHashGenerator.getPartition(topicIngestionRequest.getMessageKey(), topicMetadata.get().getPartitions());
            if(!partitionToMessageMap.containsKey(partition))
                partitionToMessageMap.put(partition, new ArrayList<>());

            PartitionMessageDto partitionMessageDto = PartitionMessageDto.builder()
                    .msgKey(topicIngestionRequest.getMessageKey())
                    .msgValue(topicIngestionRequest.getMessage())
                    .timestamp(topicIngestionRequest.getTimestamp())
                    .msgHeaders(convertMapToJson(topicIngestionRequest.getHeaders()))
                    .priority(Optional.ofNullable(topicIngestionRequest.getPriority()).orElse(1))
                    .build();

            partitionToMessageMap.get(partition).add(partitionMessageDto);
        }

        List<BasePartitionIngestion> partitionIngestionList = new ArrayList<>();
        for(Integer partition: partitionToMessageMap.keySet()) {

            BasePartitionIngestion partitionIngestion = PartitionIngestionFactory.get(
                    topicMetadata.get().getType(), PartitionTables.prefix(topicMetadata.get().getUserId(), topicName),
                    partition, partitionToMessageMap.get(partition));

            partitionIngestionList.add(partitionIngestion);
        }

        for(BasePartitionIngestion partitionIngestion: partitionIngestionList) {
            partitionIngestion.ingest(datastoreTemplate);
        }

        Counter.builder("streamgres.messages.ingested")
                .description("Messages written to topic partitions")
                .tag("user", tenantId)
                .tag("topic", topicName)
                .register(meterRegistry)
                .increment(topicIngestionRequestList.size());

    }

    /**
     * Serializes message headers to a JSON object for the {@code msg_headers} JSONB column.
     *
     * @return the JSON text, or {@code null} when there are no headers
     * @throws IllegalArgumentException if serialization fails
     */
    public static String convertMapToJson(Map<String, String> headers) {
        if(headers == null)
            return null;

        try {
            return OBJECT_MAPPER.writeValueAsString(headers);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid message headers", e);
        }
    }


}
