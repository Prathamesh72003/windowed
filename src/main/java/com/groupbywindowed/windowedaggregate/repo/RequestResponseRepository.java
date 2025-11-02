package com.groupbywindowed.windowedaggregate.repo;

import com.groupbywindowed.windowedaggregate.entity.RequestResponse;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface RequestResponseRepository extends JpaRepository<RequestResponse, Long> {
    List<RequestResponse> findByTransactionId(String transactionId);
}

