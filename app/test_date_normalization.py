"""Run: python test_date_normalization.py  (no dependencies)."""
from datetime import date, datetime

from date_normalization import normalize_date, spoken_day

TODAY = date(2026, 12, 18)  # a Friday


def ok(text, expected, **kw):
    got, err = normalize_date(text, today=TODAY, **kw)
    assert (got, err) == (expected, None), f"{text!r}: got {(got, err)}, expected {expected}"


def bad(text, contains, **kw):
    got, err = normalize_date(text, today=TODAY, **kw)
    assert got is None and err and contains.lower() in err.lower(), f"{text!r}: got {(got, err)}"


# The inputs that were rejected before the fix
ok("2026-12-19", "2026-12-19")
ok("2026-12-19T11:00:00+05:30", "2026-12-19")
ok("19 dec", "2026-12-19")
ok("19 Dec 2026", "2026-12-19")
ok("19/12/2026", "2026-12-19")
ok("19-12-2026", "2026-12-19")
ok("19/12", "2026-12-19")
ok("saturday", "2026-12-19")
ok("this saturday", "2026-12-19")
ok("शनिवार", "2026-12-19")
ok("shanivar", "2026-12-19")
ok("19", "2026-12-19", context_month=12, context_year=2026)
ok("august 5", "2027-08-05")            # 'august' used to become 'augu'
ok("5 august", "2027-08-05")
ok("5th August", "2027-08-05")
ok("5 january", "2027-01-05")           # December -> January used to say 'passed'
ok("5 जनवरी", "2027-01-05")
ok("5 sept 2027", "2027-09-05")

# Already worked, must keep working
ok("19 December", "2026-12-19")
ok("December 19", "2026-12-19")
ok("19th December", "2026-12-19")
ok("december 19th", "2026-12-19")
ok("tomorrow", "2026-12-19")
ok("kal", "2026-12-19")
ok("parson", "2026-12-20")
ok("aaj", "2026-12-18")
ok("today", "2026-12-18")
ok("18 December", "2026-12-18")
ok("next friday", "2026-12-25")
ok("next monday", "2026-12-21")

# Must stay rejected
bad("", "appointment date")
bad("friday", "today is already friday")
bad("this friday", "today is already friday")
bad("शुक्रवार", "today is already friday")
bad("19", "month")                       # no context month
bad("1 august 2026", "passed")           # explicit past year
bad("2026-12-17", "passed")
bad("30 feb", "not valid")
bad("32 dec", "not valid")
bad("blah", "which day")
bad("17", "passed", context_month=12, context_year=2026)
# A date that has only just gone by is asked again, not moved a year on (a real call offered 2027)
for gone in ("6 December", "6th December", "December 17", "17/12", "10 नवंबर", "1 october"):
    bad(gone, "passed")
# A day word with other words around it (a real call failed on this)
for phrase, expected in [("कल चलेगा", "2026-12-19"), ("कल शाम को", "2026-12-19"), ("कल 3 बजे", "2026-12-19"),
                         ("kal 3 baje", "2026-12-19"), ("tomorrow evening", "2026-12-19"), ("कल चलेगा या कल possible है", "2026-12-19"),
                         ("परसों चलेगा", "2026-12-20"), ("इस Saturday", "2026-12-19"), ("Saturday को", "2026-12-19"),
                         ("कल 19 तारीख", "2026-12-19"), ("day after tomorrow morning", "2026-12-20")]:
    ok(phrase, expected)
ok("24 December को", "2026-12-24")
ok("24 तारीख को", "2026-12-24", context_month=12, context_year=2026)
bad("कल या परसों", "two days")
bad("Saturday या फिर Sunday", "two days")
bad("कल नहीं परसों", "which day")
bad("next week", "which day")
bad("कल 25 तारीख", "month")
bad("आज Friday", "today is already friday")
# how a near date is spoken
AFTERNOON, NIGHT = datetime(2026, 12, 23, 14, 0), datetime(2026, 12, 23, 3, 26)
assert spoken_day(date(2026, 12, 23), AFTERNOON) == "today / आज"
assert spoken_day(date(2026, 12, 24), AFTERNOON) == "tomorrow / कल"
assert spoken_day(date(2026, 12, 25), AFTERNOON) == "day after tomorrow / परसों"
assert spoken_day(date(2026, 12, 28), AFTERNOON) == spoken_day(date(2026, 12, 22), AFTERNOON) == ""
assert spoken_day(date(2026, 12, 24), NIGHT) == "tomorrow / कल, Thursday"
assert spoken_day(date(2026, 12, 23), NIGHT) == "today / आज"

print("all date tests passed")

# a date said together with a time (heard on a real call, 24 Dec 2026)
from datetime import date as _d
from date_normalization import normalize_date as _n
_t = _d(2026, 12, 24)
for _p in ("25th December around 4 PM.", "25 दिसंबर को 4 बजे", "December 25 at 4:00 pm", "कल 25 December"):
    assert _n(_p, today=_t) == ("2026-12-25", None), (_p, _n(_p, today=_t))
assert _n("कल 27 December", today=_t)[0] is None
print("date-with-time tests passed")

# relative days and weekdays, as said on calls (today = Thursday 24 Dec 2026)
_DAYS = {"25": ("कल", "कल की booking कर दो", "book tomorrow", "टुमारो"),
         "26": ("परसों", "परसों की booking कर दो", "day after tomorrow", "डे आफ्टर टुमारो",
                "Saturday", "book on Saturday", "शनिवार को", "सैटरडे की"),
         "27": ("Sunday", "संडे", "इतवार को"),
         "28": ("next Monday", "मंडे", "अगले सोमवार")}
for _day, _phrases in _DAYS.items():
    for _p in _phrases:
        assert _n(_p, today=_t) == (f"2026-12-{_day}", None), (_p, _n(_p, today=_t))
print("relative-day tests passed")
