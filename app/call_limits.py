"""In-memory call admission control for the voice server (single process).

Lets any caller in, but caps cost and abuse: concurrent calls, calls per caller
per hour, calls per day, and maximum call length. Pure Python, no dependencies.
Limits are read from the environment at call time so they can be tuned in
runtime.env without code changes.
"""

from __future__ import annotations

import os
import re
import time
from collections import deque
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))


def digits(number: str | None) -> str:
    return re.sub(r"\D", "", number or "")


def mask(number: str | None) -> str:
    """Log-safe caller identity: last four digits only."""
    d = digits(number)
    return f"***{d[-4:]}" if d else "unknown"


def _env_int(name: str, default: int) -> int:
    try:
        return max(0, int(os.getenv(name, str(default)).strip()))
    except ValueError:
        return default


def max_call_seconds() -> int:
    return _env_int("MAX_CALL_SECONDS", 360) or 360


class CallLimiter:
    def __init__(self, clock=time.time, day=None):
        self._clock = clock
        self._day = day or (lambda: datetime.now(IST).date().isoformat())
        self._active: dict[str, tuple[float, bool]] = {}  # call_id -> (since, websocket_connected)
        self._recent: dict[str, deque[float]] = {}
        self._day_key = ""
        self._day_count = 0

    # --- read-only helpers -------------------------------------------------
    def active_count(self) -> int:
        return len(self._active)

    # --- admission ---------------------------------------------------------
    def admit(self, call_id: str, caller_number: str, connected: bool = False) -> tuple[bool, str]:
        """Reserve a slot. Returns (True, reason) or (False, reason).

        Re-admitting a call_id that already holds a slot is a no-op, so the
        answer webhook (connected=False) and the WebSocket (connected=True) can
        both call this for the same call without counting it twice.
        """
        now = self._clock()
        self._expire(now)
        if call_id in self._active:
            self._active[call_id] = (now, connected or self._active[call_id][1])
            return True, "already_admitted"

        max_active = _env_int("MAX_CONCURRENT_CALLS", 5)
        if max_active and len(self._active) >= max_active:
            return False, "busy"

        today = self._day()
        if today != self._day_key:
            self._day_key, self._day_count = today, 0
        max_day = _env_int("MAX_CALLS_PER_DAY", 300)
        if max_day and self._day_count >= max_day:
            return False, "daily_cap"

        key = digits(caller_number) or "anonymous"
        per_hour = _env_int("MAX_CALLS_PER_CALLER_HOUR", 30)
        if key == "anonymous":
            per_hour *= 10  # withheld numbers share one bucket, so keep it roomy
        bucket = self._recent.setdefault(key, deque())
        while bucket and bucket[0] <= now - 3600:
            bucket.popleft()
        if per_hour and len(bucket) >= per_hour:
            return False, "caller_rate"

        bucket.append(now)
        self._day_count += 1
        self._active[call_id] = (now, connected)
        if len(self._recent) > 5000:
            self._recent = {k: v for k, v in self._recent.items() if v and v[-1] > now - 3600}
        return True, "admitted"

    def release(self, call_id: str) -> None:
        self._active.pop(call_id, None)

    def _expire(self, now: float) -> None:
        """Free slots that cannot still be in use: answered calls whose audio never
        connected (60 s) and connected calls past the maximum length (+90 s)."""
        for call_id, (since, connected) in list(self._active.items()):
            limit = max_call_seconds() + 90 if connected else 60
            if now - since > limit:
                del self._active[call_id]
