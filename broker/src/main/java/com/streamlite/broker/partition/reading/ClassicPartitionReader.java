package com.streamlite.broker.partition.reading;

import com.streamlite.broker.partition.dto.PartitionMessageDto;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.List;

/**
 * Reads a classic partition in strict offset order.
 *
 * Returns up to {@code limit} messages with {@code msg_offset} greater than the committed offset,
 * oldest offset first, so every message is delivered once per consumer in the order it was
 * written. Headers and priority are not read.
 */
@Slf4j
public class ClassicPartitionReader extends BasePartitionReader {

    /**
     * @param offset last offset already consumed; the page starts after it
     * @param limit maximum number of messages to return
     */
    public ClassicPartitionReader(String tablePrefix, Integer partition, Long offset, Integer limit) {

        String partitionName = tablePrefix + "_" + "partition" + "_" + partition;
        // Ordered by offset only: a timestamp-based lower bound would skip messages
        // that were produced with an older timestamp than an earlier offset
        this.readerQuery = String.format("""
            SELECT * FROM %s
            WHERE msg_offset > %d
            ORDER BY msg_offset ASC
            LIMIT %d;
            """,
            partitionName,
            offset,
            limit
        );
    }

    @Override
    public List<PartitionMessageDto> read(JdbcTemplate datastoreTemplate) {

        return datastoreTemplate.query(readerQuery, (resultSet, rowNum) -> PartitionMessageDto.builder()
                .msgKey(readText(resultSet, "msg_key"))
                .msgValue(readText(resultSet, "msg_value"))
                .offset(resultSet.getLong("msg_offset"))
                .timestamp(resultSet.getTimestamp("timestamp").toInstant().atOffset(ZoneOffset.UTC))
                .build());

    }

    /** Decodes a {@code BYTEA} column as UTF-8, returning {@code null} for SQL NULL. */
    private static String readText(ResultSet resultSet, String column) throws SQLException {
        try (InputStream stream = resultSet.getBinaryStream(column)) {
            return stream == null ? null : new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

}
