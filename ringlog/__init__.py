"""ringlog — a thread-safe structured ring-buffer logger (stdlib only).

- Fixed-capacity ring buffer (O(1) append, oldest entries evicted)
- Level filtering (DEBUG < INFO < WARNING < ERROR < CRITICAL)
- Structured fields serialized as JSON lines
- Optional async disk flushing with size-based rotation
- Query/tail API over buffered records

    from ringlog import Logger, Level
    log = Logger("app", capacity=1000)
    log.info("started", port=8080)
    log.query(level=Level.ERROR)
"""
from .core import Level, Record, RingBuffer, Logger, JsonFormatter, TextFormatter

__all__ = ["Level", "Record", "RingBuffer", "Logger", "JsonFormatter", "TextFormatter"]
__version__ = "0.1.0"
