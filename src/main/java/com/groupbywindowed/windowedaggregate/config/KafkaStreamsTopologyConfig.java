//package com.groupbywindowed.windowedaggregate.config;
//
//import com.fasterxml.jackson.core.type.TypeReference;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import com.groupbywindowed.windowedaggregate.dto.ResponseMessage;
//import com.groupbywindowed.windowedaggregate.service.TransactionFinalizerService;
//import org.apache.kafka.common.serialization.Serdes;
//import org.apache.kafka.common.utils.Bytes;
//import org.apache.kafka.streams.StreamsBuilder;
//import org.apache.kafka.streams.kstream.*;
//import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
//import org.apache.kafka.streams.state.Stores;
//import org.apache.kafka.streams.kstream.Windowed;
//import org.apache.kafka.streams.state.WindowStore;
//import org.springframework.beans.factory.annotation.Value;
//import org.springframework.context.annotation.Bean;
//import org.springframework.context.annotation.Configuration;
//import org.springframework.kafka.annotation.EnableKafkaStreams;
//import org.springframework.util.StringUtils;
//
//import java.time.Duration;
//import java.util.HashMap;
//import java.util.Map;
//
//@Configuration
//@EnableKafkaStreams
//public class KafkaStreamsTopologyConfig {
//
//    private static final String MANUAL_WINDOW_STORE = "manual-window-store";
//    private static final String CLOSED_STORE = "closed-store";
//    private static final String WINDOWED_STORE = "windowed-store";
//
//    @Value("${app.topic.in:external_service_topic}")
//    private String inputTopic;
//
//    private final TransactionFinalizerService finalizer;
//    private final ObjectMapper objectMapper;
//
//    private static final Duration WINDOW_SIZE = Duration.ofMinutes(2);
//    private static final Duration GRACE = Duration.ofMillis(0); // no grace
//
//    public KafkaStreamsTopologyConfig(TransactionFinalizerService finalizer, ObjectMapper objectMapper) {
//        this.finalizer = finalizer;
//        this.objectMapper = objectMapper;
//    }
//
//    @Bean
//    public KStream<String, String> kStream(StreamsBuilder builder) {
//
//        // 1) Register state stores
//        KeyValueBytesStoreSupplier manualWindowSupplier = Stores.persistentKeyValueStore(MANUAL_WINDOW_STORE);
//        KeyValueBytesStoreSupplier closedSupplier = Stores.persistentKeyValueStore(CLOSED_STORE);
//
//        builder.addStateStore(Stores.keyValueStoreBuilder(manualWindowSupplier, Serdes.String(), Serdes.String()));
//        builder.addStateStore(Stores.keyValueStoreBuilder(closedSupplier, Serdes.String(), Serdes.String()));
//
//        // 2) Create input stream
//        KStream<String, String> raw = builder.stream(inputTopic, Consumed.with(Serdes.String(), Serdes.String()));
//
//        // 3) Apply custom transformer (handles early finalization)
//        KStream<String, String> postTransform = raw.transformValues(
//                new WindowStateTransformerSupplier(finalizer, objectMapper, MANUAL_WINDOW_STORE, CLOSED_STORE, WINDOW_SIZE),
//                MANUAL_WINDOW_STORE, CLOSED_STORE
//        ).filter((k, v) -> v != null && StringUtils.hasText(k));
//
//        // 4) Parse JSON -> ResponseMessage
//        KStream<String, ResponseMessage> parsed = postTransform
//                .mapValues(value -> {
//                    try {
//                        String cleaned = value.trim();
//                        if (cleaned.startsWith("\"") && cleaned.endsWith("\""))
//                            cleaned = cleaned.substring(1, cleaned.length() - 1);
//                        cleaned = cleaned.replace("\\\"", "\"");
//                        return objectMapper.readValue(cleaned, ResponseMessage.class);
//                    } catch (Exception ex) {
//                        return null;
//                    }
//                })
//                .filter((k, v) -> v != null);
//
//        // 5) Define window
//        TimeWindows windows = TimeWindows.ofSizeAndGrace(WINDOW_SIZE, GRACE);
//
//        parsed
//                .groupByKey(Grouped.with(Serdes.String(), new ResponseMessageSerde(objectMapper)))
//                .windowedBy(windows)
//                .aggregate(
//                        // Initializer
//                        () -> "{}",
//                        // Aggregator
//                        (key, value, aggJson) -> {
//                            try {
//                                Map<String, ResponseMessage> map = objectMapper.readValue(
//                                        aggJson, new TypeReference<Map<String, ResponseMessage>>() {});
//                                map.put(value.getRequestId(), value);
//                                return objectMapper.writeValueAsString(map);
//                            } catch (Exception e) {
//                                Map<String, ResponseMessage> m = new HashMap<>();
//                                m.put(value.getRequestId(), value);
//                                try {
//                                    return objectMapper.writeValueAsString(m);
//                                } catch (Exception ex) {
//                                    throw new RuntimeException(ex);
//                                }
//                            }
//                        },
//                        Materialized.<String, String, WindowStore<Bytes, byte[]>>as(WINDOWED_STORE)
//                                .withKeySerde(Serdes.String())
//                                .withValueSerde(Serdes.String())
//                )
//                .toStream()
//                .peek((windowedKey, agg) -> {
//                    try {
//                        Windowed<String> wk = windowedKey; // no cast needed
//                        Map<String, ResponseMessage> map = objectMapper.readValue(
//                                agg, new TypeReference<Map<String, ResponseMessage>>() {});
//                        System.out.printf(
//                                "[WINDOW-AGG] txn=%s windowStart=%d windowEnd=%d size=%d%n",
//                                wk.key(), wk.window().start(), wk.window().end(), map.size()
//                        );
//                    } catch (Exception e) {
//                        e.printStackTrace();
//                    }
//                })
//                .foreach((wk, agg) -> {
//                    // no-op; actual finalization done in transformer
//                });
//
//        return raw;
//    }
//}
