# Event Processing Layer

A Spring Boot worker that reads raw tracking events from MongoDB, enriches
them with user-profile context, and stores processed events for downstream
analytics.

## Place in the pipeline

```text
raw_events → processing worker → user-profile enrichment → processed_events
```

## Stack

- Java 17 and Spring Boot
- Spring Data MongoDB
- Spring Web and Actuator
- Jackson

## Domain model

| Type | Purpose |
| --- | --- |
| `Input_Event` | Raw event received from ingestion |
| `UserProfile` | Stored user-level context |
| `ProcessedEvent` | Enriched event ready for analytics |

The scheduled/worker logic lives in `ProcessingWorker`; transformation logic
is split between `EventProcessor` and `UserProfileService`.

## Run locally

1. Start MongoDB.
2. Review the database and collection settings in
   `src/main/resources/application.yaml`.
3. Start the service:

```bash
./mvnw spring-boot:run
```

Health endpoint:

```text
GET /health
```

Run tests with:

```bash
./mvnw test
```

## Related repositories

- [Event ingestion](https://github.com/CHAITANYA2605/tracker_ingestion)
- [Kafka-to-ClickHouse receiver](https://github.com/CHAITANYA2605/tracker_kafka_receiver)
- [Complete monorepo](https://github.com/CHAITANYA2605/eventandpush)
