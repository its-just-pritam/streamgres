package com.streamlite.broker.partition.ingestion.factory;

import com.streamlite.broker.partition.dto.PartitionMessageDto;
import com.streamlite.broker.partition.ingestion.*;

import java.util.List;
import java.util.Objects;

/**
 * Picks the {@link BasePartitionIngestion} implementation for a topic's partition type.
 */
public class PartitionIngestionFactory {

    /**
     * Returns the ingestion for one partition's batch.
     *
     * Only {@code "classic"} is currently wired up; distinct and priority are commented out, so
     * those and any other type get a {@link NullPartitionIngestion} that drops the messages.
     *
     * @param type the topic's partition type
     * @param partition partition index, as chosen by
     *        {@link com.streamlite.broker.partition.PartitionHashGenerator}
     */
    public static BasePartitionIngestion get(String type, String topicName, int partition, List<PartitionMessageDto> partitionMessageDtoList) {

        if(Objects.equals(type, "classic"))
            return new ClassicPartitionIngestion(topicName,partition,partitionMessageDtoList);
//        else if(Objects.equals(type, "distinct"))
//            return new DistinctPartitionIngestion(topicName,partition,partitionMessageDtoList);
//        else if(Objects.equals(type, "priority"))
//            return new PriorityPartitionIngestion(topicName,partition,partitionMessageDtoList);
        else
            return new NullPartitionIngestion();

    }

}
