package com.example.flinkdemo.service;

import com.example.flinkdemo.model.OrderEvent;
import com.example.flinkdemo.model.WindowSummary;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class FlinkEventTimeDemo {

    private static final Logger log = LoggerFactory.getLogger(FlinkEventTimeDemo.class);

    public void run() throws Exception {
        log.info("Starting Apache Flink demo with event time, watermarks, and tumbling windows");

        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(1);

        List<OrderEvent> events = List.of(
                new OrderEvent("o-100", "alice", new BigDecimal("25.50"), Instant.parse("2026-05-20T15:00:04Z")),
                new OrderEvent("o-101", "bob", new BigDecimal("19.99"), Instant.parse("2026-05-20T15:00:08Z")),
                new OrderEvent("o-102", "alice", new BigDecimal("14.25"), Instant.parse("2026-05-20T15:00:06Z")),
                new OrderEvent("o-103", "alice", new BigDecimal("42.10"), Instant.parse("2026-05-20T15:00:12Z")),
                new OrderEvent("o-104", "bob", new BigDecimal("13.40"), Instant.parse("2026-05-20T15:00:11Z")),
                new OrderEvent("o-105", "alice", new BigDecimal("55.00"), Instant.parse("2026-05-20T15:00:19Z")),
                new OrderEvent("o-106", "bob", new BigDecimal("99.90"), Instant.parse("2026-05-20T15:00:18Z"))
        );

        WatermarkStrategy<OrderEvent> watermarkStrategy = WatermarkStrategy
                .<OrderEvent>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                .withTimestampAssigner((SerializableTimestampAssigner<OrderEvent>)
                        (event, previousTimestamp) -> event.eventTime().toEpochMilli());

        DataStream<OrderEvent> stream = environment
                .fromCollection(events)
                .map((MapFunction<OrderEvent, OrderEvent>) event -> {
                    log.info("Incoming event: orderId={}, customerId={}, amount={}, eventTime={}",
                            event.orderId(), event.customerId(), event.amount(), event.eventTime());
                    return event;
                })
                .assignTimestampsAndWatermarks(watermarkStrategy);

        stream
                .keyBy(OrderEvent::customerId)
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                .aggregate(new OrderSummaryAggregate(), new WindowSummaryProcessFunction())
                .print();

        environment.execute("spring-boot-flink-event-time-demo");
    }

    private static class OrderSummaryAccumulator {
        private long count;
        private BigDecimal totalAmount = BigDecimal.ZERO;
    }

    private static class OrderSummaryAggregate implements AggregateFunction<OrderEvent, OrderSummaryAccumulator, OrderSummaryAccumulator> {

        @Override
        public OrderSummaryAccumulator createAccumulator() {
            return new OrderSummaryAccumulator();
        }

        @Override
        public OrderSummaryAccumulator add(OrderEvent value, OrderSummaryAccumulator accumulator) {
            accumulator.count++;
            accumulator.totalAmount = accumulator.totalAmount.add(value.amount());
            return accumulator;
        }

        @Override
        public OrderSummaryAccumulator getResult(OrderSummaryAccumulator accumulator) {
            return accumulator;
        }

        @Override
        public OrderSummaryAccumulator merge(OrderSummaryAccumulator a, OrderSummaryAccumulator b) {
            OrderSummaryAccumulator merged = new OrderSummaryAccumulator();
            merged.count = a.count + b.count;
            merged.totalAmount = a.totalAmount.add(b.totalAmount);
            return merged;
        }
    }

    private static class WindowSummaryProcessFunction extends ProcessWindowFunction<OrderSummaryAccumulator, WindowSummary, String, TimeWindow> {

        @Override
        public void process(
                String customerId,
                Context context,
                Iterable<OrderSummaryAccumulator> elements,
                Collector<WindowSummary> out
        ) {
            OrderSummaryAccumulator summary = elements.iterator().next();
            out.collect(new WindowSummary(
                    customerId,
                    Instant.ofEpochMilli(context.window().getStart()),
                    Instant.ofEpochMilli(context.window().getEnd()),
                    summary.count,
                    summary.totalAmount
            ));
        }
    }
}
