import json
import logging
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


_SENSITIVE_KEYS = (
    "token",
    "secret",
    "password",
    "passwd",
    "authorization",
    "api_key",
    "apikey",
    "bearer",
)
_REDACT_PATTERNS = (
    re.compile(r"(?i)\b(bearer)\s+([a-z0-9._\-]+)"),
    re.compile(r"(?i)\b(token|secret|password|api_key|apikey)\s*[:=]\s*([^\s,;]+)"),
)
def _clean_env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    return raw.split("#", 1)[0].strip()


_TZ_NAME = _clean_env("TZ") or "America/New_York"
try:
    _LOG_TZ = ZoneInfo(_TZ_NAME)
except ZoneInfoNotFoundError:
    _LOG_TZ = timezone.utc


def _redact_string(value: str) -> str:
    if not value:
        return value
    redacted = value
    for pattern in _REDACT_PATTERNS:
        redacted = pattern.sub(lambda match: f"{match.group(1)} [REDACTED]", redacted)
    return redacted


def _redact_data(value: Any) -> Any:
    if isinstance(value, dict):
        cleaned: Dict[str, Any] = {}
        for key, item in value.items():
            lowered = str(key).lower()
            if any(marker in lowered for marker in _SENSITIVE_KEYS):
                cleaned[key] = "[REDACTED]"
            else:
                cleaned[key] = _redact_data(item)
        return cleaned
    if isinstance(value, list):
        return [_redact_data(item) for item in value]
    if isinstance(value, str):
        return _redact_string(value)
    return value


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "ts": datetime.now(_LOG_TZ).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if hasattr(record, "event_code"):
            payload["event_code"] = record.event_code
        if hasattr(record, "trace_id"):
            payload["trace_id"] = record.trace_id
        if hasattr(record, "metadata") and isinstance(record.metadata, dict):
            payload["metadata"] = record.metadata
        return json.dumps(payload, ensure_ascii=True)


class RedactionFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        redacted_message = _redact_string(message)
        if redacted_message != message:
            record.msg = redacted_message
            record.args = ()
        if hasattr(record, "metadata") and isinstance(record.metadata, dict):
            record.metadata = _redact_data(record.metadata)
        return True


def configure_logging() -> None:
    log_level = (_clean_env("LOG_LEVEL") or "INFO").upper()
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    handler.addFilter(RedactionFilter())
    root = logging.getLogger()
    root.setLevel(log_level)
    handlers = [handler]
    log_file = _clean_env("LOG_FILE") or ""
    if log_file:
        log_dir = os.path.dirname(log_file)
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
        file_handler = logging.FileHandler(log_file)
        file_handler.setFormatter(JsonFormatter())
        file_handler.addFilter(RedactionFilter())
        handlers.append(file_handler)
    root.handlers = handlers


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)
