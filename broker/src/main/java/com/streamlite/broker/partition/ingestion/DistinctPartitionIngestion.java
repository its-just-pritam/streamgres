package com.streamlite.broker.partition.ingestion;

import com.streamlite.broker.partition.dto.PartitionMessageDto;

import java.util.ArrayList;
import java.util.List;

/**
 * Writes messages to a distinct partition table.
 *
 * Writing is identical to the classic type: every message is appended, including repeated keys.
 * Only the newest message per key is surfaced, by
 * {@link com.streamlite.broker.partition.reading.DistinctPartitionReader} at read time.
 */
public class DistinctPartitionIngestion extends ClassicPartitionIngestion {

    public DistinctPartitionIngestion(String tablePrefix, Integer partition, List<PartitionMessageDto> partitionMessageDtoList) {
        super(tablePrefix,partition,partitionMessageDtoList);
    }

}
