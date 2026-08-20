import logging
import re
import sys
from contextvars import ContextVar

from pythonjsonlogger.json import JsonFormatter

correlation_id: ContextVar[str | None] = ContextVar("correlation_id", default=None)
_SENSITIVE_KEY = re.compile(
    r"(?:authorization|api[_-]?key|password|secret|token|credential)", re.IGNORECASE
)
_INLINE_SECRET = re.compile(
    r"(?i)(bearer\s+)[a-z0-9._~+/=-]+|"
    r"((?:password|api[_-]?key|secret|token)\s*[=:]\s*)[^\s,;]+"
)


def _redact(value):
    if isinstance(value, dict):
        return {
            key: "***" if _SENSITIVE_KEY.search(str(key)) else _redact(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        redacted = [_redact(item) for item in value]
        return type(value)(redacted)
    if isinstance(value, str):
        return _INLINE_SECRET.sub(lambda match: f"{match.group(1) or match.group(2)}***", value)
    return value


class CorrelationFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.correlation_id = correlation_id.get()
        record.msg = _redact(record.msg)
        if record.args:
            record.args = _redact(record.args)
        for key, value in list(record.__dict__.items()):
            if _SENSITIVE_KEY.search(key):
                setattr(record, key, "***")
            elif key not in {"msg", "args"}:
                setattr(record, key, _redact(value))
        return True


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.addFilter(CorrelationFilter())
    handler.setFormatter(
        JsonFormatter(
            "%(asctime)s %(levelname)s %(name)s %(message)s %(correlation_id)s"
        )
    )

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level.upper())
