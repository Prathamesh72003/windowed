package com.groupbywindowed.windowedaggregate.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.groupbywindowed.windowedaggregate.dto.ResponseMessage;
import com.groupbywindowed.windowedaggregate.entity.RequestResponse;
import com.groupbywindowed.windowedaggregate.repo.RequestResponseRepository;
import jakarta.transaction.Transactional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.ZoneId;
import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Service
public class TransactionFinalizerService {

    private final RequestResponseRepository repository;
    private final ObjectMapper mapper;

    public TransactionFinalizerService(RequestResponseRepository repository, ObjectMapper mapper) {
        this.repository = repository;
        this.mapper = mapper;
    }

    @Transactional
    public void finalizeTransaction(String transactionId, Map<String, ResponseMessage> responses) {
        System.out.println("[FINALIZER-START] Starting finalization for txn=" + transactionId + " with " + responses.size() + " responses");
        log.info("Finalizing transaction: {}", transactionId);

        System.out.println("[FINALIZER] Querying DB for txn=" + transactionId);
        List<RequestResponse> rows = repository.findByTransactionId(transactionId);

        if (rows == null || rows.isEmpty()) {
            System.out.println("[FINALIZER-WARN] No req_res rows found for txn=" + transactionId);
            log.warn("No req_res rows for txn {}", transactionId);
            return;
        }

        System.out.println("[FINALIZER] Found " + rows.size() + " rows in DB for txn=" + transactionId);

        int updatedCount = 0;
        int defaultedCount = 0;

        for (RequestResponse row : rows) {
            String reqId = row.getRequestId();
            System.out.println("[FINALIZER] Processing row: reqId=" + reqId + " currentResJson=" + row.getResJson());

            ResponseMessage resp = responses.get(reqId);
            if (resp != null) {
                System.out.println("[FINALIZER] Found matching response for reqId=" + reqId + " resp=" + resp);
                try {
                    String resJson = mapper.writeValueAsString(resp);
                    row.setResJson(resJson);
                    System.out.println("[FINALIZER] Set resJson for reqId=" + reqId + " json=" + resJson);
                } catch (Exception e) {
                    System.err.println("[FINALIZER-ERROR] Failed to serialize response for reqId=" + reqId + ": " + e.getMessage());
                    row.setResJson(resp.toString());
                }
                row.setTaxRate(resp.getTaxRate());
                System.out.println("[FINALIZER] Set taxRate for reqId=" + reqId + " taxRate=" + resp.getTaxRate());
                updatedCount++;
            } else {
                System.out.println("[FINALIZER] No response found for reqId=" + reqId + ", setting defaults");
                row.setResJson(null);
                row.setTaxRate(5.0);
                System.out.println("[FINALIZER] Set default taxRate=5.0 for reqId=" + reqId);
                defaultedCount++;
            }

            System.out.println("[FINALIZER] Saving row for reqId=" + reqId);
            repository.save(row);
            System.out.println("[FINALIZER] Saved row for reqId=" + reqId);
        }

        System.out.println("[FINALIZER-COMPLETE] Transaction " + transactionId + " finalized: " +
                "total=" + rows.size() + " updated=" + updatedCount + " defaulted=" + defaultedCount);
        log.info("Transaction {} finalized (updated {} rows, defaulted {} rows)", transactionId, updatedCount, defaultedCount);
    }

    public Set<String> getExpectedRequestIds(String transactionId) {
        System.out.println("[FINALIZER-GET-EXPECTED] Fetching expected request IDs for txn=" + transactionId);
        List<RequestResponse> rows = repository.findByTransactionId(transactionId);
        if (rows == null) {
            System.out.println("[FINALIZER-GET-EXPECTED] No rows found for txn=" + transactionId);
            return Collections.emptySet();
        }
        Set<String> expectedIds = rows.stream()
                .map(RequestResponse::getRequestId)
                .collect(Collectors.toSet());
        System.out.println("[FINALIZER-GET-EXPECTED] Found " + expectedIds.size() + " expected request IDs for txn=" + transactionId + ": " + expectedIds);
        return expectedIds;
    }

    public Long getTransactionStartEpochMillis(String transactionId) {
        System.out.println("[FINALIZER-GET-START] Fetching start time for txn=" + transactionId);
        List<RequestResponse> rows = repository.findByTransactionId(transactionId);
        if (rows == null || rows.isEmpty()) {
            System.out.println("[FINALIZER-GET-START] No rows found for txn=" + transactionId);
            return null;
        }
        for (RequestResponse r : rows) {
            if (r.getStartTime() != null) {
                Long epochMillis = r.getStartTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
                System.out.println("[FINALIZER-GET-START] Found start time for txn=" + transactionId + ": " + r.getStartTime() + " (" + epochMillis + "ms)");
                return epochMillis;
            }
        }
        System.out.println("[FINALIZER-GET-START] No start time found in any row for txn=" + transactionId);
        return null;
    }
}