import io
import json
import logging
from contextlib import redirect_stderr

import pytest

from ai_seller_core.core.config import Settings
from ai_seller_core.core.logging import configure_logging


def _settings(**overrides: object) -> Settings:
    return Settings(
        _env_file=None,
        database_url="postgresql+asyncpg://user:db-secret@localhost/database",
        search_index_api_key="search_index-secret",
        **overrides,
    )


def _restore_logging(
    root_logger: logging.Logger,
    root_handlers: list[logging.Handler],
    root_level: int,
    named_logger_state: dict[str, tuple[list[logging.Handler], bool, int]],
) -> None:
    root_logger.handlers[:] = root_handlers
    root_logger.setLevel(root_level)
    for name, (handlers, propagate, level) in named_logger_state.items():
        logger = logging.getLogger(name)
        logger.handlers[:] = handlers
        logger.propagate = propagate
        logger.setLevel(level)


def test_tool_diagnostics_survive_production_json_formatter():
    from ai_seller_core.core.logging import _JsonFormatter

    record = logging.LogRecord("runtime", logging.DEBUG, __file__, 0, "tools prepared", (), None)
    record.tool_names = ["search_products", "knowledge.search"]
    record.available_tool_count = 2
    record.correlation_id = "correlation"
    record.arguments = {"query": "private customer message"}
    encoded = _JsonFormatter(()).format(record)
    payload = json.loads(encoded)
    assert "search_products" in payload["tool_names"]
    assert payload["available_tool_count"] == 2
    assert payload["correlation_id"] == "correlation"
    assert "private customer message" not in encoded


def test_logging_settings_are_shared_by_api_and_worker() -> None:
    root_logger = logging.getLogger()
    root_handlers = root_logger.handlers[:]
    root_level = root_logger.level
    named_loggers = ("uvicorn", "uvicorn.error", "uvicorn.access")
    named_logger_state = {
        name: (
            logging.getLogger(name).handlers[:],
            logging.getLogger(name).propagate,
            logging.getLogger(name).level,
        )
        for name in named_loggers
    }

    try:
        settings = _settings(log_level="warning", log_format="text")
        assert settings.log_level == "WARNING"
        assert settings.log_format == "text"

        for process in ("api", "worker"):
            output = io.StringIO()
            with redirect_stderr(output):
                configure_logging(process, settings)
                logging.getLogger("logging-test").info("filtered")
                logging.getLogger("logging-test").warning("visible")

            lines = output.getvalue().splitlines()
            assert len(lines) == 1
            assert "visible" in lines[0]
            assert process in lines[0]
            assert "filtered" not in lines[0]
    finally:
        _restore_logging(root_logger, root_handlers, root_level, named_logger_state)


def test_json_logging_redacts_secrets_and_includes_safe_diagnostic_extras() -> None:
    root_logger = logging.getLogger()
    root_handlers = root_logger.handlers[:]
    root_level = root_logger.level
    named_loggers = ("uvicorn", "uvicorn.error", "uvicorn.access")
    named_logger_state = {
        name: (
            logging.getLogger(name).handlers[:],
            logging.getLogger(name).propagate,
            logging.getLogger(name).level,
        )
        for name in named_loggers
    }

    try:
        output = io.StringIO()
        with redirect_stderr(output):
            configure_logging(
                "worker",
                _settings(
                    app_env="development",
                    jwt_standalone_enabled=True,
                    jwt_standalone_secret="standalone-secret",
                ),
            )
            try:
                raise RuntimeError("provider rejected token=search_index-secret standalone-secret")
            except RuntimeError:
                logging.getLogger("logging-test").exception(
                    "Background job failed",
                    extra={
                        "job_id": "job-123",
                        "queue": "inbound_dialog",
                        "kind": "process_event",
                        "payload": "private-payload",
                        "inbox_event_id": "inbox-456",
                        "session_id": "session-789",
                        "outbound_count": 1,
                        "outbox_count": 1,
                        "handoff": False,
                        "status": "delivered",
                        "outbox_id": "outbox-321",
                        "error_type": "DeliveryError",
                        "scenario_id": "scenario-1",
                        "node_id": "llm-1",
                        "model_id": "test-model",
                        "has_text": True,
                        "tool_call_count": 0,
                        "error_reason": "invalid_json",
                        "handoff_reason": "invalid_llm_result:scenario-1",
                    },
                )

        rendered = output.getvalue()
        record = json.loads(rendered)
        assert record["process"] == "worker"
        assert record["job_id"] == "job-123"
        assert record["queue"] == "inbound_dialog"
        assert record["kind"] == "process_event"
        assert record["inbox_event_id"] == "inbox-456"
        assert record["session_id"] == "session-789"
        assert record["outbound_count"] == 1
        assert record["outbox_count"] == 1
        assert record["handoff"] is False
        assert record["status"] == "delivered"
        assert record["outbox_id"] == "outbox-321"
        assert record["error_type"] == "DeliveryError"
        assert record["scenario_id"] == "scenario-1"
        assert record["node_id"] == "llm-1"
        assert record["model_id"] == "test-model"
        assert record["has_text"] is True
        assert record["tool_call_count"] == 0
        assert record["error_reason"] == "invalid_json"
        assert record["handoff_reason"] == "invalid_llm_result:scenario-1"
        assert "search_index-secret" not in rendered
        assert "standalone-secret" not in rendered
        assert "private-payload" not in rendered
    finally:
        _restore_logging(root_logger, root_handlers, root_level, named_logger_state)


@pytest.mark.parametrize("log_format", ["json", "text"])
def test_logging_redacts_personal_data_and_environment_secrets(
    monkeypatch: pytest.MonkeyPatch,
    log_format: str,
) -> None:
    root_logger = logging.getLogger()
    root_handlers = root_logger.handlers[:]
    root_level = root_logger.level
    named_loggers = ("uvicorn", "uvicorn.error", "uvicorn.access")
    named_logger_state = {
        name: (
            logging.getLogger(name).handlers[:],
            logging.getLogger(name).propagate,
            logging.getLogger(name).level,
        )
        for name in named_loggers
    }

    try:
        monkeypatch.setenv("LOG_FORMAT", log_format)
        monkeypatch.setenv("LLM_API_KEY", "startup-secret")
        output = io.StringIO()
        with redirect_stderr(output):
            configure_logging("api")
            try:
                raise RuntimeError("alice@example.com +1 (415) 555-2671 startup-secret")
            except RuntimeError:
                logging.getLogger("logging-test").exception(
                    "Failed for alice@example.com +1 (415) 555-2671"
                )

        rendered = output.getvalue()
        assert "alice@example.com" not in rendered
        assert "+1 (415) 555-2671" not in rendered
        assert "startup-secret" not in rendered
        assert "[REDACTED_EMAIL]" in rendered
        assert "[REDACTED_PHONE]" in rendered
    finally:
        _restore_logging(root_logger, root_handlers, root_level, named_logger_state)
