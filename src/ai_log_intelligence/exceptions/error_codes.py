from enum import StrEnum


class ErrorCode(StrEnum):
    description: str

    def __new__(
        cls,
        code: str,
        description: str,
    ) -> "ErrorCode":
        obj = str.__new__(cls, code)
        obj._value_ = code
        obj.description = description
        return obj

    # Validation Errors (VAL)
    INVALID_JSON_PAYLOAD = (
        "VAL-001",
        "Incoming payload is not a valid JSON document.",
    )
    SCHEMA_VALIDATION_FAILED = (
        "VAL-002",
        "Incoming payload does not conform to the event schema.",
    )

    PAYLOAD_TOO_LARGE = (
        "VAL-003",
        "Incoming payload exceeds the allowed size limit.",
    )

    # Kafka Messaging Errors (KFK)
    KAFKA_CONNECTION_FAILED = (
        "KFK-001",
        "Failed to establish a connection with Kafka.",
    )
    KAFKA_DELIVERY_FAILED = (
        "KFK-002",
        "Failed to deliver a message to Kafka.",
    )
    KAFKA_CONSUMPTION_FAILED = (
        "KFK-003",
        "Failed to consume a message from Kafka.",
    )

    KAFKA_OFFSET_COMMIT_FAILED = (
        "KFK-004",
        "Failed to commit the consumer offset.",
    )
    DLQ_PUBLISH_FAILED = (
        "KFK-005",
        "Failed to publish a dead-letter event.",
    )
    # Database Errors (DB)
    DATABASE_CONNECTION_FAILED = (
        "DB-001",
        "Failed to establish a database connection.",
    )
    DATABASE_INSERT_FAILED = (
        "DB-002",
        "Failed to persist the event in the database.",
    )
    DUPLICATE_EVENT = (
        "DB-003",
        "The event has already been processed.",
    )

    # Artificial Intelligence Errors (AI)
    MODEL_INFERENCE_FAILED = (
        "AI-001",
        "Machine learning model inference failed.",
    )
    AGENT_EXECUTION_FAILED = (
        "AI-002",
        "AI agent execution failed.",
    )
    AI_ANALYSIS_FAILED = (
        "AI-003",
        "AI-powered incident analysis failed.",
    )

    # System Errors (SYS)
    UNEXPECTED_ERROR = (
        "SYS-001",
        "An unexpected application error occurred.",
    )
