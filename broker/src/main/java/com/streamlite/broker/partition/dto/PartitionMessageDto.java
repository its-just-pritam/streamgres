package com.streamlite.broker.partition.dto;

import lombok.*;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * A message as written to or read from a partition table.
 *
 * Key and value are carried as text and stored as UTF-8 {@code BYTEA}; {@code msgHeaders} is a
 * JSON string stored as {@code JSONB}. {@code offset} is only set on reads, and {@code priority}
 * is only used by the priority partition type.
 */
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PartitionMessageDto {

    private OffsetDateTime timestamp;
    private String msgKey;
    private String msgValue;
    private String msgHeaders;
    private Integer priority;
    private Long offset;

}
