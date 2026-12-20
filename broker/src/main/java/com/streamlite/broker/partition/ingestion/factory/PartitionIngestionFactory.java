package com.streamlite.broker.partition.ingestion.factory;

import com.streamlite.broker.partition.dto.PartitionMessageDto;
import com.streamlite.broker.partition.ingestion.*;
import com.streamlite.broker.topic.model.TopicType;

import java.util.List;

/**
 * Picks the {@link BasePartitionIngestion} implementation for a topic's partition type.
 */
public class PartitionIngestionFactory {

    /**
     * Returns the ingestion for one partition's batch.
     *
     * Only {@link TopicType#CLASSIC} is currently wired up; distinct and priority are commented out, so
     * those and any other type get a {@link NullPartitionIngestion} that drops the messages.
     *
     * @param type the topic's partition type
     * @param tablePrefix schema-qualified topic name ({@link com.streamlite.broker.partition.PartitionTables#prefix})
     * @param partition partition index, as chosen by
     *        {@link com.streamlite.broker.partition.PartitionHashGenerator}
     */
    public static BasePartitionIngestion get(TopicType type, String tablePrefix, int partition, List<PartitionMessageDto> partitionMessageDtoList) {

        if(type == TopicType.CLASSIC)
            return new ClassicPartitionIngestion(tablePrefix,partition,partitionMessageDtoList);
//        else if(type == TopicType.DISTINCT)
//            return new DistinctPartitionIngestion(tablePrefix,partition,partitionMessageDtoList);
//        else if(type == TopicType.PRIORITY)
//            return new PriorityPartitionIngestion(tablePrefix,partition,partitionMessageDtoList);
        else
            return new NullPartitionIngestion();

    }

}
