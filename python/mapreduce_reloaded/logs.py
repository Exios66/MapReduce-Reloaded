"""The logs of the coordinator and worker commands, written as Go's slog
writes them, mirroring go/internal/logs."""

import json
import logging
import sys
import threading
from datetime import UTC, datetime

# The values of the -log-format and -log-level flags.
FORMATS = ("text", "json")
LEVELS = {
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warn": logging.WARNING,
    "error": logging.ERROR,
}

# slog's names of the levels Python has.
_LEVELS = {"WARNING": "WARN", "CRITICAL": "ERROR"}


def _slog(record: logging.LogRecord) -> dict[str, object]:
    """Returns record's time, level and message as slog writes them, then the
    attributes given to it, such as with extra=attrs(job="job-1"): the
    time in RFC 3339 with milliseconds and the zone's offset, and the
    level with WARNING mapped to WARN and CRITICAL to ERROR. Other level
    names are unchanged."""
    at = datetime.fromtimestamp(record.created).astimezone().isoformat(timespec="milliseconds")
    level = _LEVELS.get(record.levelname, record.levelname)
    head = {"time": at.replace("+00:00", "Z"), "level": level, "msg": record.getMessage()}
    return head | getattr(record, "attrs", {})


def attrs(**values: object) -> dict[str, dict[str, object]]:
    """Returns the extra argument of a logging call, or of a LoggerAdapter,
    that adds values to its messages as slog's attributes."""
    return {"attrs": values}


def _logfmt(v: str) -> str:
    """Quotes v as slog's text handler does, if it is empty or has a space,
    '=', '"' or a character that does not print."""
    if v and not any(c in '="' or c.isspace() or not c.isprintable() for c in v):
        return v
    return json.dumps(v, ensure_ascii=False)


class _Text(logging.Formatter):
    """Writes each record as one line of key=value pairs, as slog's text handler."""

    def format(self, record: logging.LogRecord) -> str:
        """Returns the record's time, level, message and attributes as key=value text."""
        return " ".join(f"{k}={_logfmt(str(v))}" for k, v in _slog(record).items())


class _JSON(logging.Formatter):
    """Writes each record as one JSON object, as slog's JSON handler."""

    def format(self, record: logging.LogRecord) -> str:
        """Returns the record's time, level, message and attributes as a JSON object."""
        return json.dumps(_slog(record), default=str)


def setup_logs(fmt: str, stream=None, level: str = "info"):
    """Replaces the package logger's handlers and sets its level, one of LEVELS.
    Sends logs to stream (stderr by default), using JSON when fmt is "json"
    and text otherwise."""
    h = logging.StreamHandler(stream or sys.stderr)
    h.setFormatter(_JSON() if fmt == "json" else _Text())
    root = logging.getLogger("mapreduce_reloaded")
    root.handlers[:] = [h]
    root.setLevel(LEVELS[level])


class Tail(logging.Handler):
    """Keeps the last lines logged through its logger, at most size bytes of
    them, as go/internal/logs.Tail."""

    def __init__(self, size: int):
        super().__init__()
        self._size, self._bytes, self._guard = size, bytearray(), threading.Lock()

    def logger(self, base: logging.Logger) -> logging.Logger:
        """Returns a logger that writes to base and to this. The tail holds no
        records that base drops for their level."""
        log = logging.Logger(base.name)
        log.parent = base
        log.addHandler(self)
        return log

    def emit(self, record: logging.LogRecord) -> None:
        """Adds the record's time, level and message, with any traceback."""
        try:
            text = self.format(record)
        except Exception:  # a bad logging call must not fail the user's code
            self.handleError(record)
            return
        at = datetime.fromtimestamp(record.created, UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]
        level = _LEVELS.get(record.levelname, record.levelname)
        line = f"{at}Z {level} {text}\n".encode(errors="replace")
        with self._guard:
            self._bytes += line
            if len(self._bytes) > 2 * self._size:  # not on every line
                # With the byte before, which text looks at.
                del self._bytes[: -self._size - 1]

    def text(self) -> str:
        """Returns the last lines, from the start of one unless it alone is
        longer than size."""
        with self._guard:
            if len(self._bytes) <= self._size:
                return self._bytes.decode()
            cut = bytes(self._bytes[-self._size - 1 :])
        i = cut.find(b"\n")
        return cut[i + 1 if i < len(cut) - 1 else 1 :].decode(errors="ignore")
