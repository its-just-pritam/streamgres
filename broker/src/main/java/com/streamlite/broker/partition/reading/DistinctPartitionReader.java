package com.streamlite.broker.partition.reading;

import com.streamlite.broker.partition.dto.PartitionMessageDto;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

/**
 * Reads a distinct partition, returning only the newest message for each key.
 *
 * Among messages after the committed offset (and at or after the timestamp of the message at
 * that exact offset), it keeps the one with the highest offset per {@code msg_key}, then returns
 * up to {@code limit} of those in offset order. Older values of a key that were superseded
 * before the consumer caught up are never delivered.
 *
 * If no row has {@code msg_offset} equal to the committed offset (for example offset 0, or a row
 * removed by retention) the timestamp bound is NULL and the page is empty.
 */
@Slf4j
public class DistinctPartitionReader extends BasePartitionReader {


    /**
     * @param offset last offset already consumed; also used to look up the timestamp lower bound
     * @param limit maximum number of messages to return
     */
    public DistinctPartitionReader(String tablePrefix, Integer partition, Long offset, Integer limit) {

        String partitionName = tablePrefix + "_" + "partition" + "_" + partition;
        this.readerQuery = String.format("""
            WITH boundary_time AS (
                SELECT timestamp AS ts
                FROM %s
                WHERE msg_offset = %s
            ),
            latest_per_key AS (
            SELECT DISTINCT ON (msg_key) *
            FROM %s
            WHERE timestamp >= (SELECT ts FROM boundary_time)
            AND msg_offset > %s
            ORDER BY msg_key, msg_offset DESC
            )
            SELECT *
            FROM latest_per_key
            ORDER BY msg_offset ASC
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
                        .timestamp(resultSet.getTimestamp("timestamp").toInstant().atOffset(ZoneOffset.UTC))
                        .build();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });

    }

}
