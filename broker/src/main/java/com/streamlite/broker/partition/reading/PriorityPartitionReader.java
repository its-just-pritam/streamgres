package com.streamlite.broker.partition.reading;

import com.streamlite.broker.partition.dto.PartitionMessageDto;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

/**
 * Reads a priority partition, highest priority first.
 *
 * Selects messages after the committed offset (and at or after the timestamp of some row with
 * {@code msg_offset >= offset}) and returns up to {@code limit} of them ordered by
 * {@code priority} descending. Order is not by offset and has no tiebreaker within a priority,
 * so delivery is not FIFO the way the classic type is.
 */
@Slf4j
public class PriorityPartitionReader extends BasePartitionReader {


    /**
     * @param offset last offset already consumed
     * @param limit maximum number of messages to return
     */
    public PriorityPartitionReader(String tablePrefix, Integer partition, Long offset, Integer limit) {

        String partitionName = tablePrefix + "_" + "partition" + "_" + partition;
        this.readerQuery = String.format("""
            WITH boundary_time AS (
                SELECT timestamp AS ts
                FROM %s
                WHERE msg_offset >= %s
                LIMIT 1
            )
            SELECT * FROM %s
            WHERE timestamp >= (SELECT ts FROM boundary_time)
            AND msg_offset > %s
            ORDER BY priority DESC
            LIMIT %s;
            """,
            partitionName,
            offset,
            partitionName,
            offset,
            limit
        );
    }

    @Override
    public List<PartitionMessageDto> read(JdbcTemplate datastoreTemplate) {

        return datastoreTemplate.query(readerQuery, (resultSet, rowNum) -> {
            try {
                return PartitionMessageDto.builder()
                        .msgKey(new String(resultSet.getBinaryStream("msg_key").readAllBytes()))
                        .msgValue(new String(resultSet.getBinaryStream("msg_value").readAllBytes()))
                        .offset(resultSet.getLong("msg_offset"))
                        .priority(resultSet.getInt("priority"))
                        .timestamp(resultSet.getTimestamp("timestamp").toInstant().atOffset(ZoneOffset.UTC))
                        .build();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });

    }

}
