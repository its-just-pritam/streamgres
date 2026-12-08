package com.streamlite.broker.partition.reading;

import com.streamlite.broker.partition.dto.PartitionMessageDto;
import com.streamlite.broker.partition.exception.PartitionIngestionException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

/**
 * Reads the next page of messages from one partition table after a consumer's committed offset.
 *
 * The query is built in the constructor from the topic, partition, offset and page size, and
 * each partition type decides how the page is selected and ordered.
 */
@Slf4j
public abstract class BasePartitionReader {

    /** SQL for the page, with all values already formatted in. */
    protected String readerQuery;

    /**
     * Runs the query and maps each row to a {@link PartitionMessageDto} with its offset set.
     *
     * @return the page, possibly empty
     */
    public abstract List<PartitionMessageDto> read(JdbcTemplate datastoreTemplate);

}
