# AI Log Intelligence

![CI](https://github.com/melekinac/ai-log-intelligence/actions/workflows/ci.yml/badge.svg)

An event-driven log processing and classification platform built with Apache Kafka, Python, and PostgreSQL.

## Overview

AI Log Intelligence addresses the challenge of collecting,
validating, classifying, and persisting application logs
across distributed services.

The platform separates message ingestion, validation,
classification, and persistence into independent stages.

## Architecture

```mermaid
flowchart TD
    A[Log Event Generator] --> B[Kafka Producer]
    B --> C[raw-logs]
    C --> D[Validation Consumer]
    D --> E{Valid event?}
    E -->|Yes| F[processed-logs]
    E -->|No| G[dead-letter-logs]
    F --> H[Storage Consumer]
    H --> I[Rule-based Classifier]
    I --> J[(PostgreSQL)]
```

## Key Features

- Event-driven architecture with Apache Kafka
- Versioned event schema and Pydantic validation
- Idempotent Kafka producer configuration
- Explicit consumer offset management
- Dead Letter Queue for invalid events
- Structured JSON logging
- Centralized error codes
- Versioned, regex-based error classification
- Transactional PostgreSQL persistence
- Event-level deduplication using unique identifiers
- Automated testing, linting, and static type checking

## Technology Stack

| Technology     | Purpose                             |
| -------------- | ----------------------------------- |
| Python 3.12    | Application development             |
| Apache Kafka   | Event streaming                     |
| PostgreSQL 17  | Persistent analytical storage       |
| Psycopg 3      | Database connectivity               |
| Pydantic       | Schema and configuration validation |
| Docker Compose | Local infrastructure                |
| pytest         | Unit testing                        |
| Ruff           | Linting and formatting              |
| Mypy           | Static type checking                |
| GitHub Actions | Continuous integration              |

## Error Classification

The classifier uses deterministic, ordered rules
and records the matched rule identifier and classifier version.

| Category       | Example                        |
| -------------- | ------------------------------ |
| DATABASE       | Database connection failed     |
| NETWORK        | Connection refused             |
| TIMEOUT        | Request timed out              |
| AUTHENTICATION | Invalid authentication token   |
| RESOURCE       | Out of memory                  |
| APPLICATION    | Unhandled exception            |
| UNKNOWN        | Unrecognized failure           |
| NON_ERROR      | Payment completed successfully |

## Getting Started

### Prerequisites

- Python 3.12
- Docker and Docker Compose
- Git

### Installation

```powershell
git clone https://github.com/melekinac/ai-log-intelligence.git
cd ai-log-intelligence

python -m venv .venv
.\.venv\Scripts\Activate.ps1

Copy-Item .env.example .env

python -m pip install -e ".[dev]"
docker compose up -d
docker compose ps
```

The provided environment configuration is intended
for local development only. Do not use it in production.

### Create Kafka Topics

```powershell
docker exec log-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic raw-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

docker exec log-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic processed-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

docker exec log-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic dead-letter-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 --config retention.ms=604800000
```

### Run the Pipeline

Generate sample events:

```powershell
python -m ai_log_intelligence.producer_main --count 10
```

Validate and route events:

```powershell
python -m ai_log_intelligence.consumer_main --idle-timeout 15
```

Classify and persist events:

```powershell
python -m ai_log_intelligence.storage_main --idle-timeout 15
```

## Example Analytics Query

```sql
SELECT
    service,
    error_category,
    COUNT(*) AS event_count
FROM analytics.log_events
GROUP BY service, error_category
ORDER BY event_count DESC;
```

## Reliability and Delivery Semantics

The platform implements at-least-once processing.
Consumer offsets are committed only after successful
downstream delivery or database persistence.

PostgreSQL uses the event identifier as a primary key
and `ON CONFLICT DO NOTHING` to prevent duplicate rows
when an event is delivered again.

Invalid events are routed to a dedicated Dead Letter Queue.

## Testing

```powershell
ruff check .
ruff format --check .
mypy src
python -m pytest tests/unit
```

### Local Validation Results

- 86 passing unit tests
- Successful Kafka-to-PostgreSQL processing
- Invalid JSON and schema rejection verified
- Duplicate event persistence prevented
- 241 unique records persisted during local testing

These results represent functional verification,
not a production throughput benchmark.

## Current Scope and Future Improvements

The current implementation uses deterministic,
rule-based classification rather than machine learning.
It is a local, single-broker development environment.

Potential future improvements:

- Machine learning-based anomaly detection
- AI-assisted root cause analysis
- Batch processing and performance benchmarking
- Automated infrastructure integration tests
- Monitoring and alerting
- Production security and high availability

## Author

**Melek İnaç**

Software Developer | AI Engineering
