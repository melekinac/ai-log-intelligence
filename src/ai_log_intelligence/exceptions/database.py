from ai_log_intelligence.exceptions.error_codes import ErrorCode


class DatabaseConnectionError(Exception):
    error_code = ErrorCode.DATABASE_CONNECTION_FAILED


class DatabaseInsertError(Exception):
    error_code = ErrorCode.DATABASE_INSERT_FAILED
