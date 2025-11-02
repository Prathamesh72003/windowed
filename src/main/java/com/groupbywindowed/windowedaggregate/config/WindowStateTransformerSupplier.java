//package com.groupbywindowed.windowedaggregate.config;
//
//import com.fasterxml.jackson.databind.ObjectMapper;
//import com.groupbywindowed.windowedaggregate.dto.ResponseMessage;
//import com.groupbywindowed.windowedaggregate.service.TransactionFinalizerService;
//import org.apache.kafka.streams.kstream.ValueTransformerWithKey;
//import org.apache.kafka.streams.kstream.ValueTransformerWithKeySupplier;
//import org.apache.kafka.streams.processor.*;
//import org.apache.kafka.streams.state.KeyValueStore;
//import org.springframework.context.annotation.Configuration;
//import org.springframework.kafka.annotation.EnableKafkaStreams;
//
//import java.time.Duration;
//import java.util.*;
//import java.util.concurrent.ConcurrentHashMap;
//
//public class WindowStateTransformerSupplier implements ValueTransformerWithKeySupplier<String, String, String> {
//
//    private final TransactionFinalizerService finalizer;
//    private final ObjectMapper objectMapper;
//    private final String manualStoreName;
//    private final String closedStoreName;
//    private final Duration windowSize;
//
//    public WindowStateTransformerSupplier(TransactionFinalizerService finalizer,
//                                          ObjectMapper objectMapper,
//                                          String manualStoreName,
//                                          String closedStoreName,
//                                          Duration windowSize) {
//        this.finalizer = finalizer;
//        this.objectMapper = objectMapper;
//        this.manualStoreName = manualStoreName;
//        this.closedStoreName = closedStoreName;
//        this.windowSize = windowSize;
//    }
//
//    @Override
//    public ValueTransformerWithKey<String, String, String> get() {
//        return new ValueTransformerWithKey<>() {
//
//            private ProcessorContext context;
//            private KeyValueStore<String, String> manualStore;
//            private KeyValueStore<String, String> closedStore;
//            private final Map<String, Long> txnWindowMap = new ConcurrentHashMap<>();
//
//            @Override
//            @SuppressWarnings("unchecked")
//            public void init(ProcessorContext context) {
//                this.context = context;
//                this.manualStore = (KeyValueStore<String, String>) context.getStateStore(manualStoreName);
//                this.closedStore = (KeyValueStore<String, String>) context.getStateStore(closedStoreName);
//
//                // Schedule a periodic punctuator for cleanup and finalization checks
//                context.schedule(
//                        Duration.ofSeconds(10),
//                        PunctuationType.WALL_CLOCK_TIME,
//                        this::punctuate
//                );
//            }
//
//            @Override
//            public String transform(String key, String value) {
//                try {
//                    if (key == null || value == null) return null;
//
//                    // CLEANUP: remove extra quotes or escape chars
//                    String cleaned = value.trim();
//                    if (cleaned.startsWith("\"") && cleaned.endsWith("\"")) {
//                        cleaned = cleaned.substring(1, cleaned.length() - 1);
//                    }
//                    cleaned = cleaned.replace("\\\"", "\"");
//
//                    ResponseMessage msg = objectMapper.readValue(cleaned, ResponseMessage.class);
//                    String txnId = msg.getTransactionId();
//                    if (txnId == null) return null;
//
//                    // Skip closed transactions
//                    if (closedStore.get(txnId) != null) return null;
//
//                    // --- Determine window boundaries based on DB start time ---
//                    long startTs = finalizer.getTransactionStartEpochMillis(txnId);
//                    if (startTs <= 0) startTs = context.timestamp();
//
//                    long windowStart = startTs;
//                    long windowEnd = windowStart + windowSize.toMillis();
//                    txnWindowMap.put(txnId, windowEnd);
//
//                    // --- Update manual store ---
//                    Map<String, ResponseMessage> txnMap = new HashMap<>();
//                    String existingJson = manualStore.get(txnId);
//                    if (existingJson != null) {
//                        txnMap = objectMapper.readValue(existingJson, objectMapper.getTypeFactory()
//                                .constructMapType(HashMap.class, String.class, ResponseMessage.class));
//                    }
//
//                    txnMap.put(msg.getRequestId(), msg);
//                    manualStore.put(txnId, objectMapper.writeValueAsString(txnMap));
//
//                    // --- Early Finalization Check ---
//                    Set<String> expected = finalizer.getExpectedRequestIds(txnId);
//                    int expectedCount =expected.size();
//                    if (txnMap.size() >= expectedCount && expectedCount > 0) {
//                        System.out.printf("[EARLY-FINALIZE] txn=%s reached expected count (%d). Finalizing early.%n",
//                                txnId, expectedCount);
//                        finalizer.finalizeTransaction(txnId, txnMap);
//                        closedStore.put(txnId, "CLOSED");
//                        manualStore.delete(txnId);
//                        txnWindowMap.remove(txnId);
//                    }
//
//                    return objectMapper.writeValueAsString(msg);
//
//                } catch (Exception e) {
//                    e.printStackTrace();
//                    return null;
//                }
//            }
//
//
//            private void punctuate(long timestamp) {
//                try {
//                    long now = System.currentTimeMillis();
//
//                    for (Map.Entry<String, Long> entry : txnWindowMap.entrySet()) {
//                        String txnId = entry.getKey();
//                        long windowEnd = entry.getValue();
//
//                        if (now >= windowEnd) {
//                            String storedJson = manualStore.get(txnId);
//                            if (storedJson == null) {
//                                txnWindowMap.remove(txnId);
//                                continue;
//                            }
//
//                            Map<String, ResponseMessage> map = objectMapper.readValue(
//                                    storedJson,
//                                    objectMapper.getTypeFactory()
//                                            .constructMapType(HashMap.class, String.class, ResponseMessage.class)
//                            );
//
//                            System.out.printf("[PUNCTUATOR] Finalized txn %s (window %d-%d) size=%d%n",
//                                    txnId, windowEnd - windowSize.toMillis(), windowEnd, map.size());
//
//                            finalizer.finalizeTransaction(txnId, map);
//
//                            closedStore.put(txnId, "CLOSED");
//                            manualStore.delete(txnId);
//                            txnWindowMap.remove(txnId);
//                        }
//                    }
//                } catch (Exception e) {
//                    e.printStackTrace();
//                }
//            }
//
//            @Override
//            public void close() {
//                // no-op
//            }
//        };
//    }
//}
