//package com.groupbywindowed.windowedaggregate.config;
//
//import com.fasterxml.jackson.core.type.TypeReference;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import com.groupbywindowed.windowedaggregate.dto.ResponseMessage;
//import com.groupbywindowed.windowedaggregate.service.TransactionFinalizerService;
//import org.apache.kafka.streams.processor.AbstractProcessor;
//import org.apache.kafka.streams.processor.ProcessorContext;
//import org.apache.kafka.streams.state.KeyValueStore;
//import org.apache.kafka.streams.kstream.Windowed;
//
//import java.util.Date;
//import java.util.Map;
//import java.util.Set;
//
//public class AggregateFinalizeProcessor extends AbstractProcessor<Windowed<String>, String> {
//
//    private final TransactionFinalizerService finalizer;
//    private final ObjectMapper mapper;
//    private final String closedStoreName;
//
//    private KeyValueStore<String, String> closedStore;
//
//    public AggregateFinalizeProcessor(TransactionFinalizerService finalizer, ObjectMapper mapper, String closedStoreName) {
//        this.finalizer = finalizer;
//        this.mapper = mapper;
//        this.closedStoreName = closedStoreName;
//    }
//
//    @Override
//    public void init(ProcessorContext context) {
//        super.init(context);
//        this.closedStore = (KeyValueStore<String, String>) context.getStateStore(closedStoreName);
//    }
//
//    @Override
//    public void process(Windowed<String> key, String aggregateJson) {
//        String txnId = key.key();
//        long windowStart = key.window().start();
//        long windowEnd = key.window().end();
//        System.out.printf("[AGG] Received aggregate update for txn=%s windowStart=%d windowEnd=%d at %s%n", txnId, windowStart, windowEnd, new Date());
//
//        if (closedStore.get(txnId) != null) {
//            System.out.printf("[AGG] txn %s already closed; ignoring aggregate%n", txnId);
//            return;
//        }
//
//        Map<String, ResponseMessage> responses;
//        try {
//            if (aggregateJson == null || aggregateJson.trim().isEmpty()) {
//                responses = Map.of();
//            } else {
//                responses = mapper.readValue(aggregateJson, new TypeReference<Map<String, ResponseMessage>>() {});
//            }
//        } catch (Exception e) {
//            System.err.printf("[AGG] Failed to parse aggregate JSON for txn %s: %s%n", txnId, e.getMessage());
//            responses = Map.of();
//        }
//
//        // Check expected set from DB
//        try {
//            Set<String> expected = finalizer.getExpectedRequestIds(txnId);
//            if (expected != null && expected.size() == responses.size()) {
//                // Early finalize
//                System.out.printf("[EARLY] All responses present for txn %s (count=%d). Finalizing now.%n", txnId, responses.size());
//                finalizer.finalizeTransaction(txnId, responses);
//                closedStore.put(txnId, "CLOSED");
//                return;
//            }
//        } catch (Exception e) {
//            System.err.printf("[ERROR] error while checking expected reqs for txn %s: %s%n", txnId, e.getMessage());
//        }
//
//        // If this is the window-final emission (i.e., window ended), finalize with defaults for missing responses.
//        // Kafka Streams will emit a last record at window end (depending on timing and grace). Because we set zero grace,
//        // late events beyond window will be dropped by Kafka Streams.
//        //
//        // Heuristic: finalize when processing time is after windowEnd (approx). This is not perfect but is consistent
//        // with window semantics: the last emission for a window often occurs at/after window end.
//        long now = System.currentTimeMillis();
//        if (now >= windowEnd) {
//            System.out.printf("[FINALIZE-WINDOW] Window ended for txn %s (windowEnd=%d). Finalizing with %d responses.%n", txnId, windowEnd, responses.size());
//            finalizer.finalizeTransaction(txnId, responses);
//            closedStore.put(txnId, "CLOSED");
//        } else {
//            // This is an intermediate update; we don't finalize yet.
//            System.out.printf("[AGG-UPDATE] Intermediate aggregate for txn %s (size=%d). WindowEnd=%d now=%d%n", txnId, responses.size(), windowEnd, now);
//        }
//    }
//}
//
