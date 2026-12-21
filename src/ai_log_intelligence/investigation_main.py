import json
import logging

import psycopg

from ai_log_intelligence.agents.investigation_agent import (
    InvestigationAgent,
)
from ai_log_intelligence.agents.tools import InvestigationTools
from ai_log_intelligence.config.logging import configure_logging
from ai_log_intelligence.config.settings import Settings
from ai_log_intelligence.exceptions.error_codes import ErrorCode
from ai_log_intelligence.llm.ollama_provider import OllamaProvider
from ai_log_intelligence.ml.anomaly_detector import MODEL_VERSION
from ai_log_intelligence.persistence.postgres_investigation_repository import (
    PostgresInvestigationRepository,
)

logger = logging.getLogger(__name__)


def main() -> int:
    settings = Settings()
    configure_logging(settings)

    try:
        if settings.postgres_password is None:
            raise ValueError("PostgreSQL password must be configured.")

        with psycopg.connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_db,
            user=settings.postgres_user,
            password=settings.postgres_password.get_secret_value(),
            autocommit=True,
            options=("-c default_transaction_read_only=on -c statement_timeout=5000"),
        ) as connection:
            repository = PostgresInvestigationRepository(connection)

            incident = repository.fetch_latest_anomaly(MODEL_VERSION)

            if incident is None:
                logger.info("No anomaly available for investigation.")
                return 0

            agent = InvestigationAgent(
                provider=OllamaProvider(settings),
                tools=InvestigationTools(
                    source=repository,
                    incident=incident,
                ),
            )

            result = agent.investigate(incident)

            print(
                json.dumps(
                    {
                        "model": settings.ollama_model,
                        "incident": incident.to_context(),
                        "evidence": result.evidence,
                        "report": result.report,
                    },
                    indent=4,
                    ensure_ascii=False,
                )
            )

            return 0

    except Exception as exc:
        logger.exception(
            "Anomaly investigation failed",
            extra={
                "operation": "investigate_anomaly",
                "status": "failed",
                "error": {
                    "code": ErrorCode.AGENT_EXECUTION_FAILED,
                    "type": type(exc).__name__,
                },
            },
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
