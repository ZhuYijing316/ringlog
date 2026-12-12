"""Ring buffer, records, formatters, filtering and async rotation."""
import json
import os
import threading
import time
from collections import deque
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import IntEnum


class Level(IntEnum):
    DEBUG = 10
    INFO = 20
    WARNING = 30
    ERROR = 40
    CRITICAL = 50

    @classmethod
    def parse(cls, value):
        if isinstance(value, cls):
            return value
        name = str(value).upper()
        if name in cls.__members__:
            return cls[name]
        raise ValueError(f"unknown level: {value}")


@dataclass
class Record:
    ts: float
    level: Level
    logger: str
    message: str
    fields: dict = field(default_factory=dict)

    @property
    def iso(self):
        return datetime.fromtimestamp(self.ts, timezone.utc).isoformat(timespec="milliseconds")

    def to_dict(self):
        d = asdict(self)
        d["level"] = self.level.name
        d["ts"] = self.iso
        return d


class JsonFormatter:
    def format(self, rec):
        return json.dumps(rec.to_dict(), ensure_ascii=False, sort_keys=True)


class TextFormatter:
    def __init__(self, fmt="{ts} [{level}] {logger}: {message}"):
        self.fmt = fmt

    def format(self, rec):
        extra = " ".join(f"{k}={v!r}" for k, v in rec.fields.items())
        msg = rec.message + (f" ({extra})" if extra else "")
        return self.fmt.format(ts=rec.iso, level=rec.level.name, logger=rec.logger, message=msg)


class RingBuffer:
    """Fixed-capacity FIFO buffer. Thread-safe via an external lock."""

    def __init__(self, capacity, lock=None):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self._items = deque(maxlen=capacity)
        self._lock = lock or threading.RLock()

    def append(self, record):
        with self._lock:
            self._items.append(record)

    def __len__(self):
        with self._lock:
            return len(self._items)

    def snapshot(self):
        """Return a shallow copy of all records, ordered oldest to newest."""
        with self._lock:
            return list(self._items)

    def clear(self):
        with self._lock:
            self._items.clear()

    def tail(self, n):
        with self._lock:
            return list(self._items)[-n:] if n > 0 else []


class Logger:
    """Structured logger with a bounded in-memory buffer plus optional async sink."""

    def __init__(self, name="app", capacity=1000, level=Level.DEBUG,
                 formatter=None, sink=None, rotate_bytes=0, max_backups=3):
        self.name = name
        self.min_level = Level.parse(level)
        self.buffer = RingBuffer(capacity)
        self.formatter = formatter or JsonFormatter()
        self.sink = sink                 # callable(str) -> None, or a path str
        self.rotate_bytes = rotate_bytes
        self.max_backups = max_backups
        self._lock = threading.RLock()
        self._queue = deque()
        self._worker = None
        self._stop = threading.Event()
        self._written = 0

    # ---- logging --------------------------------------------------------
    def log(self, level, message, **fields):
        lvl = Level.parse(level)
        if lvl < self.min_level:
            return None
        rec = Record(ts=time.time(), level=lvl, logger=self.name,
                     message=str(message), fields=dict(fields))
        self.buffer.append(rec)
        if self.sink is not None:
            line = self.formatter.format(rec) + "\n"
            if callable(self.sink):
                self.sink(line)
            else:
                with self._lock:
                    self._queue.append(line)
                    self._ensure_worker()
        return rec

    def debug(self, message, **kw):
        return self.log(Level.DEBUG, message, **kw)

    def info(self, message, **kw):
        return self.log(Level.INFO, message, **kw)

    def warning(self, message, **kw):
        return self.log(Level.WARNING, message, **kw)

    def error(self, message, **kw):
        return self.log(Level.ERROR, message, **kw)

    def critical(self, message, **kw):
        return self.log(Level.CRITICAL, message, **kw)

    def exception(self, message, exc, **kw):
        kw.setdefault("exc_type", type(exc).__name__)
        kw.setdefault("exc_msg", str(exc))
        return self.error(message, **kw)

    # ---- async disk sink ------------------------------------------------
    def _ensure_worker(self):
        if self._worker is None or not self._worker.is_alive():
            self._stop.clear()
            self._worker = threading.Thread(target=self._flush_loop, daemon=True,
                                            name=f"ringlog-{self.name}")
            self._worker.start()

    def _flush_loop(self):
        while not self._stop.is_set():
            with self._lock:
                batch = list(self._queue)
                self._queue.clear()
            if batch:
                self._write_lines(batch)
            self._stop.wait(0.05)

    def _write_lines(self, lines):
        path = self.sink
        with self._lock:
            for line in lines:
                if self.rotate_bytes and os.path.exists(path) \
                        and os.path.getsize(path) + len(line.encode()) > self.rotate_bytes:
                    self._rotate(path)
                with open(path, "a", encoding="utf-8") as f:
                    f.write(line)
                self._written += 1

    def _rotate(self, path):
        for i in range(self.max_backups - 1, 0, -1):
            src = f"{path}.{i}"
            dst = f"{path}.{i + 1}"
            if os.path.exists(src):
                if os.path.exists(dst):
                    os.remove(dst)
                os.rename(src, dst)
        if os.path.exists(path):
            os.rename(path, f"{path}.1")

    def flush(self, timeout=2):
        """Drain pending lines and stop the background worker."""
        self._stop.set()
        if self._worker and self._worker.is_alive():
            self._worker.join(timeout)
        with self._lock:
            batch = list(self._queue)
            self._queue.clear()
        if batch and isinstance(self.sink, str):
            self._write_lines(batch)
        return len(batch)

    def close(self):
        return self.flush()

    # ---- querying -------------------------------------------------------
    def query(self, level=None, since=None, until=None, logger=None, contains=None, limit=None):
        """Filter buffered records; all predicates are ANDed."""
        lvl = Level.parse(level) if level is not None else None
        out = []
        for rec in self.buffer.snapshot():
            if lvl is not None and rec.level < lvl:
                continue
            if since is not None and rec.ts < since:
                continue
            if until is not None and rec.ts > until:
                continue
            if logger is not None and rec.logger != logger:
                continue
            if contains is not None and contains.lower() not in rec.message.lower():
                continue
            out.append(rec)
        if limit is not None and limit >= 0:
            out = out[-limit:]
        return out

    def tail(self, n=10):
        return self.buffer.tail(n)

    def count_by_level(self):
        counts = {}
        for rec in self.buffer.snapshot():
            counts[rec.level.name] = counts.get(rec.level.name, 0) + 1
        return counts

    def stats(self):
        return {
            "buffered": len(self.buffer),
            "capacity": self.buffer.capacity,
            "written": self._written,
            "levels": self.count_by_level(),
        }

    def __repr__(self):
        return f"Logger({self.name!r}, buffered={len(self.buffer)})"
