package com.streamlite.broker.consumer.dto;

import lombok.Getter;
import lombok.Setter;

import java.util.List;

/** REST view of a consumer group on a topic, with its committed offset for each partition. */
@Setter
@Getter
public class ConsumerResponseDto {

    private String topic;
    private String name;
    private List<PartitionSpecDto> partitionSpec;


}
