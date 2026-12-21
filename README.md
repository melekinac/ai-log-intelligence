# AI Log Intelligence

An event-driven log intelligence platform combining reliable
data processing, machine learning-based anomaly detection,
and LLM-powered incident investigation.

The platform transforms application logs into structured,
classified, and analyzable operational data.

## Architecture

```mermaid
flowchart TD
    A[Application Log Generator] --> B[Kafka: raw-logs]
    B --> C[Validation Pipeline]
    C -->|Valid| D[Kafka: processed-logs]
    C -->|Invalid| E[Kafka: dead-letter-logs]
    D --> F[Classification and Persistence]
    F --> G[(PostgreSQL)]
    G --> H[Isolation Forest]
    H --> I[Anomaly Windows]
    I --> J[Investigation Agent]
    J --> K[Ollama / Qwen3]
    J --> L[Read-only Analysis Tools]
    L --> G
    J --> M[Incident Report]
```

## Core Features

- Event-driven log ingestion using Apache Kafka.
- Versioned log schemas and strict payload validation.
- Structured logging and centralized error codes.
- Dead-letter routing for invalid messages.
- Explicit Kafka offset management.
- Duplicate event prevention using PostgreSQL constraints.
- Rule-based error classification.
- Service-specific Isolation Forest anomaly detection.
- Threshold calibration on independent validation datasets.
- Local LLM-powered investigation with actual tool calling.
- Provider-independent LLM interface.
- Bounded agent execution and read-only investigation tools.
- Automated quality checks and unit testing.

## Technology Stack

| Layer             | Technology     |
| ----------------- | -------------- |
| Language          | Python 3.12    |
| Messaging         | Apache Kafka   |
| Database          | PostgreSQL 17  |
| Data Validation   | Pydantic       |
| Machine Learning  | Scikit-learn   |
| Model Persistence | Joblib         |
| LLM Runtime       | Ollama         |
| LLM               | Qwen3          |
| Infrastructure    | Docker Compose |
| Testing           | Pytest         |
| Code Quality      | Ruff, Mypy     |
| CI                | GitHub Actions |

## Machine Learning

The anomaly detection layer uses service-specific
Isolation Forest models operating on five-minute log windows.

Features:

- Total log count
- Error rate
- Warning rate
- Critical error rate

Each model is trained on synthetic normal observations.
Its decision threshold is calibrated using a separate
validation dataset and evaluated on an independent test dataset.

### Model Evaluation — Isolation Forest V2

| Service           | Precision |  Recall | F1 Score |
| ----------------- | --------: | ------: | -------: |
| auth-service      |    91.26% |  94.00% |   92.61% |
| order-service     |    92.86% |  97.50% |   95.12% |
| inventory-service |    95.24% | 100.00% |   97.56% |
| payment-service   |    88.05% |  99.50% |   93.43% |

These results are based on synthetic evaluation data
and do not establish production performance guarantees.

## Agentic Investigation

The investigation agent autonomously selects from
a restricted set of analysis tools.

Available tools:

- `get_error_breakdown`
- `get_previous_summary`

The agent collects database evidence before generating
an incident report containing likely causes,
supporting observations, and recommended next steps.

The LLM does not execute arbitrary SQL or modify
database records.

### Example Investigation

A demonstrated payment-service incident contained:

| Metric      | Previous Period | Anomalous Window |
| ----------- | --------------: | ---------------: |
| Log count   |              50 |               50 |
| Error count |               2 |               38 |
| Error rate  |              4% |              76% |

The anomaly was detected by Isolation Forest V2.

The investigation agent identified 38 database-related
errors, including 10 critical errors, and generated
an evidence-based incident report.

Root cause statements are hypotheses requiring
further operational verification.

## Project Structure

```text
ai-log-intelligence/
├── src/
│   └── ai_log_intelligence/
│       ├── agents/
│       ├── config/
│       ├── domain/
│       ├── exceptions/
│       ├── llm/
│       ├── messaging/
│       ├── ml/
│       ├── persistence/
│       └── services/
├── infra/
│   └── postgres/
├── tests/
│   └── unit/
├── .github/
│   └── workflows/
├── .env.example
├── docker-compose.yml
└── pyproject.toml
```

## Getting Started

### Prerequisites

- Python 3.12
- Docker Desktop or Docker Engine with Compose
- Ollama

### 1. Clone the repository

```bash
git clone https://github.com/melekinac/ai-log-intelligence.git
cd ai-log-intelligence
```

### 2. Create the Python environment

```bash
python -m venv .venv
```

Windows CMD:

```cmd
.venv\Scripts\activate
copy .env.example .env
```

Linux/macOS:

```bash
source .venv/bin/activate
cp .env.example .env
```

Configure the required PostgreSQL password in `.env`.

```bash
python -m pip install -e ".[dev]"
```

### 3. Start the infrastructure

```bash
docker compose up -d
docker compose ps
```

Create Kafka topics:

```bash
docker exec log-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic raw-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec log-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic processed-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec log-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic dead-letter-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 --config retention.ms=604800000
```

PostgreSQL initialization scripts are executed when
a new database volume is initialized.

If upgrading an existing database, apply the required
schema changes separately without removing existing data.

### 4. Train anomaly detection models

```bash
python -m ai_log_intelligence.train_anomaly_main
```

Model artifacts are generated locally under
`artifacts/models/`.

### 5. Generate and process demonstration events

```bash
python -m ai_log_intelligence.demo_anomaly_main
python -m ai_log_intelligence.consumer_main --idle-timeout 15
python -m ai_log_intelligence.storage_main --idle-timeout 15
```

### 6. Detect anomalies

```bash
python -m ai_log_intelligence.anomaly_main --lookback-hours 24
```

### 7. Run the investigation agent

Ensure the Ollama server is running.

```bash
ollama pull qwen3:1.7b
python -m ai_log_intelligence.investigation_main
```

The agent uses a local model by default and requires
no external LLM API key.

## Quality Assurance

```bash
python -m pip check
ruff check .
ruff format --check .
mypy src
python -m pytest tests/unit
```

The test suite covers validation, messaging, persistence
logic, anomaly detection, LLM responses, tool restrictions,
and agent orchestration.

## Design Guarantees and Limitations

- Kafka processing follows an at-least-once design.
- PostgreSQL event identifiers prevent duplicate inserts.
- Anomaly detection is performed in batch on log windows.
- Model evaluation uses synthetic datasets.
- The local LLM may produce inaccurate hypotheses.
- Kafka runs with a single broker for local development.
- Production deployment would require additional
  security, observability, resilience, and validation.

## Author

Melek İnaç

Software Developer | AI Engineering MSc Student
