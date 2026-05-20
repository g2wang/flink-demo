# Spring Boot Apache Flink Demo

This project is a small Apache Flink demo wrapped in a Spring Boot application.

It demonstrates:

- event-time processing
- bounded out-of-orderness watermarks
- tumbling event-time windows
- per-customer aggregation over a small stream of order events

## Project structure

- `FlinkDemoApplication` starts Spring Boot and runs the Flink pipeline on startup.
- `FlinkEventTimeDemo` creates a local Flink job using in-memory sample events.
- `OrderEvent` represents the incoming stream.
- `WindowSummary` represents the aggregated window result.

## How it works

The demo feeds a bounded collection of order events into Flink. Each event carries its own event timestamp.
Flink then:

1. extracts event time from each event
2. applies a watermark strategy with 2 seconds of allowed out-of-orderness
3. groups events by `customerId`
4. uses 10-second tumbling event-time windows
5. prints each window summary to the console

## Run

```bash
mvn spring-boot:run
```

You can also build the jar:

```bash
mvn clean package
java -jar target/flink-demo-0.0.1-SNAPSHOT.jar
```
