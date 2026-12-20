package com.streamlite.broker.partition.ingestion;

import com.streamlite.broker.partition.dto.PartitionMessageDto;

import java.util.ArrayList;
import java.util.List;

/**
 * Appends messages to a priority partition table, storing each message's {@code priority}
 * alongside it.
 *
 * Unlike {@link ClassicPartitionIngestion}, values are formatted directly into one
 * {@code INSERT} per message rather than bound as parameters, so quotes in a key, value or
 * header break the statement.
 */
public class PriorityPartitionIngestion extends BasePartitionIngestion {

    /**
     * Prepares one insert per message for {@code <tablePrefix>_partition_<partition>} (the prefix is the schema-qualified topic name); nothing is
     * written until {@link #ingest}.
     */
    public PriorityPartitionIngestion(String tablePrefix, Integer partition, List<PartitionMessageDto> partitionMessageDtoList) {

        ingestionQueries = new ArrayList<>();
        String partitionName = tablePrefix + "_" + "partition" + "_" + partition;

        for(PartitionMessageDto partitionMessageDto: partitionMessageDtoList) {

            String ingestionQuery = String.format("""
            INSERT INTO %s (
                priority,
                timestamp,
                msg_key,
                msg_value,
                msg_headers
            ) VALUES (
                '%d',        -- priority
                '%s',        -- timestamp
                '%s',        -- msg_key (BYTEA hex)
                '%s',        -- msg_value (BYTEA hex)
                '%s'         -- JSONB
            );
            """,
            partitionName,
            partitionMessageDto.getPriority(),
            partitionMessageDto.getTimestamp(),
            partitionMessageDto.getMsgKey(),
            partitionMessageDto.getMsgValue(),
            partitionMessageDto.getMsgHeaders()
            );

            ingestionQueries.add(ingestionQuery);
        }
    }

}
