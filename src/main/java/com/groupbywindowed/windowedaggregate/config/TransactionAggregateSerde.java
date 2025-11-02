package com.groupbywindowed.windowedaggregate.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

public class TransactionAggregateSerde implements Serde<WindowedAggregationTopology.TransactionAggregate> {

    private final ObjectMapper mapper;

    public TransactionAggregateSerde(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Serializer<WindowedAggregationTopology.TransactionAggregate> serializer() {
        return (topic, data) -> {
            try {
                return mapper.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new RuntimeException("Failed to serialize TransactionAggregate", e);
            }
        };
    }

    @Override
    public Deserializer<WindowedAggregationTopology.TransactionAggregate> deserializer() {
        return (topic, data) -> {
            try {
                return mapper.readValue(data, WindowedAggregationTopology.TransactionAggregate.class);
            } catch (Exception e) {
                throw new RuntimeException("Failed to deserialize TransactionAggregate", e);
            }
        };
    }
}
