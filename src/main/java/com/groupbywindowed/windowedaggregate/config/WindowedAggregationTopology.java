package com.groupbywindowed.windowedaggregate.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.groupbywindowed.windowedaggregate.dto.ResponseMessage;
import com.groupbywindowed.windowedaggregate.service.TransactionFinalizerService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.processor.*;
import org.apache.kafka.streams.state.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.time.Duration;
import java.util.*;

@Configuration
@EnableKafkaStreams
public class WindowedAggregationTopology {

    private static final String WINDOWED_STORE = "txn-aggregate-window-store";
    private static final String FINALIZED_STORE = "txn-finalized-store";
    private static final Duration WINDOW_SIZE = Duration.ofMinutes(2);

    private final ObjectMapper objectMapper;
    private final TransactionFinalizerService finalizer;

    public WindowedAggregationTopology(ObjectMapper objectMapper, TransactionFinalizerService finalizer) {
        this.objectMapper = objectMapper;
        this.finalizer = finalizer;
    }

    // --- Custom Timestamp Extractor ---
    public static class TransactionStartTimeExtractor implements TimestampExtractor {
        private final TransactionFinalizerService finalizer;
        private final ObjectMapper objectMapper;

        public TransactionStartTimeExtractor(TransactionFinalizerService finalizer, ObjectMapper objectMapper) {
            this.finalizer = finalizer;
            this.objectMapper = objectMapper;
        }

        @Override
        public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
            try {
                String value = (String) record.value();
                if (value == null) return System.currentTimeMillis();

                if (value.startsWith("\"") && value.endsWith("\"")) {
                    value = value.substring(1, value.length() - 1).replace("\\\"", "\"");
                }

                ResponseMessage msg = objectMapper.readValue(value, ResponseMessage.class);
                if (msg.getTransactionId() == null) return System.currentTimeMillis();

                Long dbStartTime = finalizer.getTransactionStartEpochMillis(msg.getTransactionId());
                if (dbStartTime != null) {
                    System.out.println("[EXTRACTOR] Using dbStartTime for txn=" + msg.getTransactionId() + " -> " + dbStartTime);
                    return dbStartTime;
                }

            } catch (Exception e) {
                System.err.println("[ERROR] [TimestampExtractor] Failed to extract timestamp: " + e.getMessage());
            }
            return System.currentTimeMillis();
        }
    }

    @Bean
    public KStream<String, String> kStream(StreamsBuilder builder) {
        System.out.println("\n========== [INIT] STARTING WINDOWED GROUP-BY AGGREGATION ==========");

        // Persistent store for finalized flags
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(FINALIZED_STORE),
                Serdes.String(),
                Serdes.Boolean()
        ));

        // STEP 1: Read input stream
        KStream<String, String> input = builder.stream(
                "external_service_topic",
                Consumed.with(Serdes.String(), Serdes.String())
                        .withTimestampExtractor(new TransactionStartTimeExtractor(finalizer, objectMapper))
        );
        System.out.println("[STEP-1] Subscribed to topic: external_service_topic");

        // STEP 2: Parse JSON
        KStream<String, ResponseMessage> parsed = input
                .peek((k, v) -> System.out.println("[STEP-2] Incoming raw message -> key=" + k + ", value=" + v))
                .mapValues(value -> {
                    try {
                        if (value.startsWith("\"") && value.endsWith("\"")) {
                            value = value.substring(1, value.length() - 1).replace("\\\"", "\"");
                        }
                        ResponseMessage msg = objectMapper.readValue(value, ResponseMessage.class);
                        System.out.println("[STEP-2.2] Parsed JSON -> transactionId=" + msg.getTransactionId() +
                                ", requestId=" + msg.getRequestId());
                        return msg;
                    } catch (Exception e) {
                        System.err.println("[ERROR] Failed to parse message: " + e.getMessage());
                        return null;
                    }
                })
                .filter((k, v) -> v != null && v.getTransactionId() != null);

        // STEP 3: Re-key
        KStream<String, ResponseMessage> rekeyed = parsed.selectKey((k, v) -> v.getTransactionId());
        System.out.println("[STEP-3] Re-keyed stream created");

        // STEP 4: Group by transactionId
        KGroupedStream<String, ResponseMessage> grouped = rekeyed.groupByKey(
                Grouped.with(Serdes.String(), new ResponseMessageSerde(objectMapper))
        );
        System.out.println("[STEP-4] Grouped stream created");

        // STEP 5: Define window
        TimeWindows txnWindow = TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE);
        System.out.println("[STEP-5] Window size = " + WINDOW_SIZE.toMinutes() + " minutes");

        // STEP 6: Aggregation
        KTable<Windowed<String>, TransactionAggregate> aggregated = grouped
                .windowedBy(txnWindow)
                .aggregate(
                        TransactionAggregate::new,
                        (txnId, response, aggregate) -> {
                            if (aggregate.getTransactionId() == null) {
                                aggregate.setTransactionId(txnId);
                                Long dbStartTime = finalizer.getTransactionStartEpochMillis(txnId);
                                Long eventTime = dbStartTime != null ? dbStartTime : System.currentTimeMillis();
                                aggregate.setFirstEventTime(eventTime);
                                aggregate.setExpectedRequestIds(finalizer.getExpectedRequestIds(txnId));
                                System.out.println("[STEP-6] New aggregate for txn=" + txnId + ", firstEventTime=" + eventTime);
                            }

                            aggregate.getResponses().put(response.getRequestId(), response);
                            aggregate.setLastUpdateTime(System.currentTimeMillis());

                            return aggregate;
                        },
                        Materialized.<String, TransactionAggregate, WindowStore<Bytes, byte[]>>as(WINDOWED_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new TransactionAggregateSerde(objectMapper))
                );

        System.out.println("[STEP-6 COMPLETE] Aggregation materialized to store: " + WINDOWED_STORE);

        // STEP 7: Early and Late Finalization + Deduplication
        aggregated.toStream().transform(() -> new Transformer<Windowed<String>, TransactionAggregate, KeyValue<String, String>>() {
            private ProcessorContext context;
            private KeyValueStore<String, Boolean> finalizedStore;

            @Override
            @SuppressWarnings("unchecked")
            public void init(ProcessorContext context) {
                this.context = context;
                this.finalizedStore = (KeyValueStore<String, Boolean>) context.getStateStore(FINALIZED_STORE);

                // Schedule periodic finalization
                this.context.schedule(Duration.ofSeconds(30), PunctuationType.WALL_CLOCK_TIME, timestamp -> {
                    long now = System.currentTimeMillis();
                    try (KeyValueIterator<Windowed<String>, ValueAndTimestamp<TransactionAggregate>> iterator =
                                 ((ReadOnlyWindowStore<String, ValueAndTimestamp<TransactionAggregate>>) context.getStateStore(WINDOWED_STORE)).all()) {
                        while (iterator.hasNext()) {
                            KeyValue<Windowed<String>, ValueAndTimestamp<TransactionAggregate>> kv = iterator.next();
                            TransactionAggregate agg = kv.value.value(); // FIXED HERE
                            if (agg == null || agg.isFinalized()) continue;

                            String txnId = agg.getTransactionId();
                            if (txnId == null) continue;

                            if (Boolean.TRUE.equals(finalizedStore.get(txnId))) continue;

                            long windowEnd = agg.getFirstEventTime() + Duration.ofMinutes(2).toMillis();
                            if (now >= windowEnd) {
                                System.out.println("[STEP-7] [LATE FINALIZATION] txn=" + txnId + ", [WINDOW END]windowEnd= " + windowEnd);
                                finalizer.finalizeTransaction(txnId, agg.getResponses());
                                agg.setFinalized(true);
                                finalizedStore.put(txnId, true);
                            }
                        }
                    } catch (Exception e) {
                        System.err.println("[ERROR] [PUNCTUATOR] " + e.getMessage());
                    }
                });

            }

            @Override
            public KeyValue<String, String> transform(Windowed<String> key, TransactionAggregate value) {
                if (value == null) return null;
                String txnId = key.key();

                // Early Finalization
                if (!value.isFinalized()
                        && value.getExpectedRequestIds() != null
                        && value.getResponses().keySet().containsAll(value.getExpectedRequestIds())
                        && !Boolean.TRUE.equals(finalizedStore.get(txnId))) {

                    System.out.println("[EARLY FINALIZATION] txn=" + txnId);
                    finalizer.finalizeTransaction(txnId, value.getResponses());
                    value.setFinalized(true);
                    finalizedStore.put(txnId, true);
                }

                return KeyValue.pair(txnId, "Processed txn=" + txnId);
            }

            @Override
            public void close() {}
        }, WINDOWED_STORE, FINALIZED_STORE);

        System.out.println("========== [INIT COMPLETE] WINDOWED AGGREGATION WITH CLUSTER DEDUP ==========\n");
        return input;
    }

    // --- DTO ---
    public static class TransactionAggregate {
        private String transactionId;
        private Long firstEventTime;
        private Long lastUpdateTime;
        private Map<String, ResponseMessage> responses = new HashMap<>();
        private Set<String> expectedRequestIds;
        private boolean finalized = false;

        public String getTransactionId() { return transactionId; }
        public void setTransactionId(String transactionId) { this.transactionId = transactionId; }
        public Long getFirstEventTime() { return firstEventTime; }
        public void setFirstEventTime(Long firstEventTime) { this.firstEventTime = firstEventTime; }
        public Long getLastUpdateTime() { return lastUpdateTime; }
        public void setLastUpdateTime(Long lastUpdateTime) { this.lastUpdateTime = lastUpdateTime; }
        public Map<String, ResponseMessage> getResponses() { return responses; }
        public void setResponses(Map<String, ResponseMessage> responses) { this.responses = responses; }
        public Set<String> getExpectedRequestIds() { return expectedRequestIds; }
        public void setExpectedRequestIds(Set<String> expectedRequestIds) { this.expectedRequestIds = expectedRequestIds; }
        public boolean isFinalized() { return finalized; }
        public void setFinalized(boolean finalized) { this.finalized = finalized; }

        @Override
        public String toString() {
            return "TransactionAggregate{" +
                    "transactionId='" + transactionId + '\'' +
                    ", firstEventTime=" + firstEventTime +
                    ", lastUpdateTime=" + lastUpdateTime +
                    ", responses=" + (responses != null ? responses.size() : 0) +
                    ", expectedRequestIds=" + expectedRequestIds +
                    ", finalized=" + finalized +
                    '}';
        }
    }
}
