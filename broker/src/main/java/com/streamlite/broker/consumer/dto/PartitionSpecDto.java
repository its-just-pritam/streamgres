package com.streamlite.broker.consumer.dto;

import lombok.Getter;
import lombok.Setter;

import java.time.OffsetDateTime;

/** Committed position of a consumer group on one partition, as returned by the REST API. */
@Setter
@Getter
public class PartitionSpecDto {

    private Integer id;
    /** Last acknowledged message offset; the next read returns messages with a strictly greater offset. */
    private Long offset;
    private OffsetDateTime createdAt;
    private OffsetDateTime updatedAt;

}
