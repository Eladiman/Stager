"""Where log lines go: readable text on stdout, and JSON lines in a file for a log collector.

The file is for a sidecar such as Fluent Bit, which reads it and sends the lines on. It rotates, so it
never uses more than LOG_FILE_MAX_MB x LOG_FILE_COUNT of disk; the stager keeps no lines in memory.

Pass values worth searching for as fields: `logger.warning("...", extra={"habitat_id": habitat_id})`.
"""
from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

TEXT_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"
MEGABYTE = 1024 * 1024
# What every record has; anything else on it came from `extra`.
STANDARD_FIELDS = frozenset(vars(logging.makeLogRecord({}))) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    """One record as one line of JSON, an exception's traceback included."""

    def format(self, record: logging.LogRecord) -> str:
        fields = {name: value for name, value in vars(record).items() if name not in STANDARD_FIELDS}
        fields |= {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            fields["exception"] = self.formatException(record.exc_info)
        return json.dumps(fields, default=str, ensure_ascii=False)


def configure_logging(level: str, file: Path | None = None, *, max_mb: int = 10, count: int = 4) -> None:
    """Send every log line to stdout and, when `file` is given, to that file as JSON."""
    stdout = logging.StreamHandler(sys.stdout)
    stdout.setFormatter(logging.Formatter(TEXT_FORMAT))
    handlers: list[logging.Handler] = [stdout]
    if file is not None:  # a missing folder is an error here: better at startup than lost logs
        rotating = RotatingFileHandler(file, maxBytes=max_mb * MEGABYTE, backupCount=count - 1, encoding="utf-8")
        rotating.setFormatter(JsonFormatter())
        handlers.append(rotating)
    logging.basicConfig(level=level, handlers=handlers, force=True)
