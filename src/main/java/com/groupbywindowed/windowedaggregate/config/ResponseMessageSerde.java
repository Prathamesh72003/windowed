package com.groupbywindowed.windowedaggregate.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.groupbywindowed.windowedaggregate.dto.ResponseMessage;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

public class ResponseMessageSerde implements Serde<ResponseMessage> {

    private final ObjectMapper mapper;

    public ResponseMessageSerde(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Serializer<ResponseMessage> serializer() {
        return (topic, data) -> {
            try {
                return data == null ? null : mapper.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new RuntimeException("Error serializing ResponseMessage", e);
            }
        };
    }

    @Override
    public Deserializer<ResponseMessage> deserializer() {
        return (topic, bytes) -> {
            try {
                return (bytes == null || bytes.length == 0)
                        ? null
                        : mapper.readValue(bytes, ResponseMessage.class);
            } catch (Exception e) {
                return null;
            }
        };
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {}

    @Override
    public void close() {}
}
