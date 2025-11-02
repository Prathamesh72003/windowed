package com.groupbywindowed.windowedaggregate.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.groupbywindowed.windowedaggregate.dto.ResponseMessage;
import com.groupbywindowed.windowedaggregate.service.TransactionFinalizerService;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

@Configuration
@EnableKafkaStreams
public class WindowedAggregationTopology {

    private static final String WINDOWED_STORE = "txn-aggregate-window-store";
    private static final Duration WINDOW_SIZE = Duration.ofMinutes(2);

    private final ObjectMapper objectMapper;
    private final TransactionFinalizerService finalizer;

    public WindowedAggregationTopology(ObjectMapper objectMapper, TransactionFinalizerService finalizer) {
        this.objectMapper = objectMapper;
        this.finalizer = finalizer;
    }

    @Bean
    public KStream<String, String> kStream(StreamsBuilder builder) {
        System.out.println("========== STARTING WINDOWED GROUP-BY AGGREGATION ==========");

        KStream<String, String> input = builder.stream("external_service_topic",
                Consumed.with(Serdes.String(), Serdes.String()));

        KStream<String, ResponseMessage> parsed = input
                .mapValues(value -> {
                    try {
                        if (value.startsWith("\"") && value.endsWith("\"")) {
                            value = value.substring(1, value.length() - 1)
                                    .replace("\\\"", "\"");
                        }
                        return objectMapper.readValue(value, ResponseMessage.class);
                    } catch (Exception e) {
                        System.err.println("[ERROR] Failed to parse message: " + e.getMessage());
                        return null;
                    }
                })
                .filter((k, v) -> v != null && v.getTransactionId() != null);

        // Step 1: Re-key the stream by transactionId
        KStream<String, ResponseMessage> rekeyed = parsed.selectKey((k, v) -> v.getTransactionId());

        // Step 2: Group by key (transactionId)
        KGroupedStream<String, ResponseMessage> grouped = rekeyed.groupByKey(
                Grouped.with(Serdes.String(), new ResponseMessageSerde(objectMapper)));

        // Step 3: Windowed aggregation
        TimeWindows txnWindow = TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE);

        KTable<Windowed<String>, TransactionAggregate> aggregated = grouped
                .windowedBy(txnWindow)
                .aggregate(
                        TransactionAggregate::new,
                        (txnId, response, aggregate) -> {
                            if (aggregate.getTransactionId() == null) {
                                aggregate.setTransactionId(txnId);
                                Long dbStartTime = finalizer.getTransactionStartEpochMillis(txnId);
                                aggregate.setFirstEventTime(dbStartTime != null ? dbStartTime : System.currentTimeMillis());
                                aggregate.setExpectedRequestIds(finalizer.getExpectedRequestIds(txnId));
                            }

                            aggregate.getResponses().put(response.getRequestId(), response);
                            aggregate.setLastUpdateTime(System.currentTimeMillis());

                            // Early finalization check
                            if (aggregate.getExpectedRequestIds() != null &&
                                    aggregate.getResponses().keySet().containsAll(aggregate.getExpectedRequestIds())) {
                                System.out.println("[EARLY FINALIZATION] txn=" + txnId);
                                finalizer.finalizeTransaction(txnId, aggregate.getResponses());
                            }

                            return aggregate;
                        },
                        Materialized.<String, TransactionAggregate, WindowStore<Bytes, byte[]>>as(WINDOWED_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new TransactionAggregateSerde(objectMapper))
                );

        // Step 4: Convert to stream and handle window closure (finalization)
        aggregated.toStream()
                .peek((windowedKey, agg) -> {
                    long windowEnd = windowedKey.window().end();
                    long now = System.currentTimeMillis();

                    if (now >= windowEnd) {
                        System.out.println("[WINDOW EXPIRED] txn=" + agg.getTransactionId() +
                                " -> Finalizing with " + agg.getResponses().size() + " responses");
                        finalizer.finalizeTransaction(agg.getTransactionId(), agg.getResponses());
                    }
                });

        System.out.println("========== WINDOWED AGGREGATION INITIALIZED ==========");
        return input;
    }

    // --- TransactionAggregate DTO ---
    public static class TransactionAggregate {
        private String transactionId;
        private Long firstEventTime;
        private Long lastUpdateTime;
        private Map<String, ResponseMessage> responses = new HashMap<>();
        private Set<String> expectedRequestIds;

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
    }
}
