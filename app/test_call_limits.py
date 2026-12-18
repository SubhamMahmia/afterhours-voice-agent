"""Run: python test_call_limits.py  (no dependencies)."""
import os

from call_limits import CallLimiter, digits, mask, max_call_seconds

clock = {"t": 1000.0}
day = {"d": "2026-12-18"}


def fresh(**env):
    for key in ("MAX_CONCURRENT_CALLS", "MAX_CALLS_PER_CALLER_HOUR", "MAX_CALLS_PER_DAY", "MAX_CALL_SECONDS"):
        os.environ.pop(key, None)
    os.environ.update({k: str(v) for k, v in env.items()})
    clock["t"] = 1000.0
    day["d"] = "2026-12-18"
    return CallLimiter(clock=lambda: clock["t"], day=lambda: day["d"])


# helpers
assert digits("+91 98303-33246") == "919830333246"
assert mask("+919830333246") == "***3246" and mask("") == "unknown"

# any number of different callers is fine up to the concurrency cap
lim = fresh(MAX_CONCURRENT_CALLS=3)
for i in range(3):
    assert lim.admit(f"c{i}", f"+9198000000{i:02d}") == (True, "admitted")
assert lim.admit("c3", "+919800000003") == (False, "busy")
lim.release("c0")
assert lim.admit("c3", "+919800000003")[0] is True

# answer webhook + websocket for the same call count once
lim = fresh(MAX_CONCURRENT_CALLS=1)
assert lim.admit("call1", "+919800000001") == (True, "admitted")
assert lim.admit("call1", "+919800000001", connected=True) == (True, "already_admitted")
assert lim.active_count() == 1

# per-caller hourly rate, then recovers after an hour
lim = fresh(MAX_CALLS_PER_CALLER_HOUR=2)
for i in range(2):
    assert lim.admit(f"a{i}", "+919800000001")[0]
    lim.release(f"a{i}")
assert lim.admit("a2", "+919800000001") == (False, "caller_rate")
assert lim.admit("b0", "+919800000002")[0] is True          # other callers unaffected
clock["t"] += 3601
assert lim.admit("a3", "+919800000001")[0] is True

# withheld numbers share one roomy bucket
lim = fresh(MAX_CALLS_PER_CALLER_HOUR=1, MAX_CONCURRENT_CALLS=50)
results = [lim.admit(f"x{i}", "")[0] for i in range(10)]
assert all(results) and lim.admit("x10", "") == (False, "caller_rate")

# daily cap resets on a new IST day
lim = fresh(MAX_CALLS_PER_DAY=2, MAX_CALLS_PER_CALLER_HOUR=99)
assert lim.admit("d0", "+919800000001")[0] and lim.admit("d1", "+919800000002")[0]
lim.release("d0"); lim.release("d1")
assert lim.admit("d2", "+919800000003") == (False, "daily_cap")
day["d"] = "2026-12-19"
assert lim.admit("d2", "+919800000003")[0] is True

# slots free themselves: never-connected after 60 s, connected after max length + 90 s
lim = fresh(MAX_CONCURRENT_CALLS=1, MAX_CALL_SECONDS=100)
assert lim.admit("n0", "+919800000001")[0]
clock["t"] += 30
assert lim.admit("n1", "+919800000002") == (False, "busy")
clock["t"] += 40                                            # 70 s, never connected
assert lim.admit("n1", "+919800000002")[0] is True
lim.admit("n1", "+919800000002", connected=True)
clock["t"] += 150                                           # connected, under 100 + 90
assert lim.admit("n2", "+919800000003") == (False, "busy")
clock["t"] += 50                                            # past 190 s
assert lim.admit("n2", "+919800000003")[0] is True

# settings: zero means "no limit" for the counters; bad values fall back to defaults
lim = fresh(MAX_CONCURRENT_CALLS=0, MAX_CALLS_PER_CALLER_HOUR=0, MAX_CALLS_PER_DAY=0)
assert all(lim.admit(f"z{i}", "+919800000001")[0] for i in range(20))
os.environ["MAX_CALL_SECONDS"] = "abc"
assert max_call_seconds() == 360
os.environ["MAX_CALL_SECONDS"] = "0"
assert max_call_seconds() == 360
os.environ.pop("MAX_CALL_SECONDS")
print("all call_limits tests passed")
