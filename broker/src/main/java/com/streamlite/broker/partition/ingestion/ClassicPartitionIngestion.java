package com.streamlite.broker.partition.ingestion;

import com.streamlite.broker.partition.dto.PartitionMessageDto;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Appends messages to a classic partition table.
 *
 * Each message becomes a row with a fresh {@code msg_offset} from the table's sequence, so
 * offsets follow insertion order within the batch. Key and value are stored as UTF-8 bytes,
 * headers as JSONB; any {@code priority} on the message is ignored. Also used for the distinct
 * type via {@link DistinctPartitionIngestion}.
 */
public class ClassicPartitionIngestion extends BasePartitionIngestion {

    private final String insertQuery;
    private final List<Object[]> rows;

    /**
     * Prepares one parameterised insert for {@code <tablePrefix>_partition_<partition>} (the prefix is the schema-qualified topic name) and the
     * bound rows for every message; nothing is written until {@link #ingest}.
     */
    public ClassicPartitionIngestion(String tablePrefix, Integer partition, List<PartitionMessageDto> partitionMessageDtoList) {

        String partitionName = tablePrefix + "_" + "partition" + "_" + partition;

        // Values are bound as parameters, so quotes or backslashes in a message cannot break the statement
        this.insertQuery = String.format("""
                INSERT INTO %s (timestamp, msg_key, msg_value, msg_headers)
                VALUES (?, ?, ?, ?::jsonb)
                """, partitionName);

        this.rows = new ArrayList<>();
        for(PartitionMessageDto partitionMessageDto: partitionMessageDtoList) {
            rows.add(new Object[] {
                    partitionMessageDto.getTimestamp(),
                    toBytes(partitionMessageDto.getMsgKey()),
                    toBytes(partitionMessageDto.getMsgValue()),
                    partitionMessageDto.getMsgHeaders()
            });
        }
    }

    /** Inserts all rows with a single JDBC batch. */
    @Override
    protected void execute(JdbcTemplate datastoreTemplate) {
        datastoreTemplate.batchUpdate(insertQuery, rows);
    }

    private static byte[] toBytes(String value) {
        return value == null ? null : value.getBytes(StandardCharsets.UTF_8);
    }

}
