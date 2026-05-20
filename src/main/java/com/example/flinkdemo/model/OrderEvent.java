package com.example.flinkdemo.model;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderEvent(
        String orderId,
        String customerId,
        BigDecimal amount,
        Instant eventTime
) {
}
