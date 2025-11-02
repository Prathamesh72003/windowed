//package com.groupbywindowed.windowedaggregate.config;
//
//import org.apache.kafka.streams.kstream.ValueTransformerWithKeySupplier;
//import org.apache.kafka.streams.kstream.ValueTransformerWithKey;
//import org.apache.kafka.streams.processor.ProcessorContext;
//import org.apache.kafka.streams.state.KeyValueStore;
//import org.springframework.util.StringUtils;
//
//import java.util.Date;
//
//public class ClosedFilteringTransformerSupplier implements ValueTransformerWithKeySupplier<String, String, String> {
//
//    private final String closedStoreName;
//
//    public ClosedFilteringTransformerSupplier(String closedStoreName) {
//        this.closedStoreName = closedStoreName;
//    }
//
//    @Override
//    public ValueTransformerWithKey<String, String, String> get() {
//        return new ValueTransformerWithKey<>() {
//            private KeyValueStore<String, String> closedStore;
//            @Override
//            public void init(ProcessorContext context) {
//                this.closedStore = (KeyValueStore<String, String>) context.getStateStore(closedStoreName);
//            }
//
//            @Override
//            public String transform(String readOnlyKey, String value) {
//                if (!StringUtils.hasText(readOnlyKey) || value == null) return value;
//                if (closedStore.get(readOnlyKey) != null) {
//                    // already closed -> drop (return null so downstream filters it out)
//                    System.out.printf("[CLOSED-FILTER] Dropping message for closed txn %s at %s%n", readOnlyKey, new Date());
//                    return null;
//                }
//                return value;
//            }
//
//            @Override
//            public void close() { }
//        };
//    }
//}
//
