//package com.groupbywindowed.windowedaggregate.config;
//
//
//import com.fasterxml.jackson.core.type.TypeReference;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import com.groupbywindowed.windowedaggregate.dto.ResponseMessage;
//import org.apache.kafka.common.serialization.Deserializer;
//import org.apache.kafka.common.serialization.Serde;
//import org.apache.kafka.common.serialization.Serializer;
//
//import java.util.HashMap;
//import java.util.Map;
//
//public class ResponseMessageMapSerde implements Serde<Map<String, ResponseMessage>> {
//
//    private final ObjectMapper mapper;
//
//    public ResponseMessageMapSerde(ObjectMapper mapper) {
//        this.mapper = mapper;
//    }
//
//    @Override
//    public Serializer<Map<String, ResponseMessage>> serializer() {
//        return (topic, data) -> {
//            try {
//                return data == null ? null : mapper.writeValueAsBytes(data);
//            } catch (Exception e) {
//                throw new RuntimeException("Error serializing ResponseMessage map", e);
//            }
//        };
//    }
//
//    @Override
//    public Deserializer<Map<String, ResponseMessage>> deserializer() {
//        return (topic, bytes) -> {
//            try {
//                if (bytes == null || bytes.length == 0) {
//                    return new HashMap<>();
//                }
//                return mapper.readValue(bytes, new TypeReference<Map<String, ResponseMessage>>() {});
//            } catch (Exception e) {
//                e.printStackTrace();
//                return new HashMap<>();
//            }
//        };
//    }
//
//    @Override
//    public void configure(Map<String, ?> configs, boolean isKey) {}
//
//    @Override
//    public void close() {}
//}
//
