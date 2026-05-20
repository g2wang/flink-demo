package com.example.flinkdemo.model;

import java.math.BigDecimal;
import java.time.Instant;

public record WindowSummary(
        String customerId,
        Instant windowStart,
        Instant windowEnd,
        long eventCount,
        BigDecimal totalAmount
) {
}
