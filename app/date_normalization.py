"""Deterministic Indian-local date normalization for the dental tool boundary.

Accepts ISO dates, day-first numeric dates (19/12/2026), spoken English and
Hinglish ("19 dec", "december 19th", "kal", "next friday", "शनिवार") and returns
(YYYY-MM-DD, None) or (None, caller-safe clarification text).
"""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

try:
    IST = ZoneInfo("Asia/Kolkata")
except ZoneInfoNotFoundError:  # Windows dev machines without the optional tzdata wheel.
    from datetime import timezone
    IST = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")

_MONTH_NAMES = (
    "january", "february", "march", "april", "may", "june", "july",
    "august", "september", "october", "november", "december",
)
MONTHS: dict[str, int] = {name: number for number, name in enumerate(_MONTH_NAMES, 1)}
MONTHS.update({name[:3]: number for number, name in enumerate(_MONTH_NAMES, 1)})
MONTHS["sept"] = 9
MONTHS.update({
    "जनवरी": 1, "फरवरी": 2, "फ़रवरी": 2, "मार्च": 3, "अप्रैल": 4, "मई": 5, "जून": 6,
    "जुलाई": 7, "अगस्त": 8, "सितंबर": 9, "सितम्बर": 9, "अक्टूबर": 10, "अक्तूबर": 10,
    "नवंबर": 11, "नवम्बर": 11, "दिसंबर": 12, "दिसम्बर": 12,
})

_WEEKDAY_NAMES = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
WEEKDAYS: dict[str, int] = {}
for _i, _name in enumerate(_WEEKDAY_NAMES):
    WEEKDAYS[_name.lower()] = _i
    WEEKDAYS[_name.lower()[:3]] = _i
WEEKDAYS.update({
    "somvar": 0, "somwar": 0, "mangalvar": 1, "mangalwar": 1, "budhvar": 2, "budhwar": 2,
    "guruvar": 3, "guruwar": 3, "veervar": 3, "shukravar": 4, "shukrawar": 4,
    "shanivar": 5, "shaniwar": 5, "ravivar": 6, "raviwar": 6, "itwar": 6,
    "सोमवार": 0, "मंगलवार": 1, "बुधवार": 2, "गुरुवार": 3, "बृहस्पतिवार": 3,
    "शुक्रवार": 4, "शनिवार": 5, "रविवार": 6,
})
# Speech-to-text often writes English day names in Hindi script.
for _i, _spellings in enumerate((
        "मंडे मन्डे", "ट्यूसडे ट्यूज़डे ट्यूजडे", "वेडनेसडे वेडनसडे वेन्सडे", "थर्सडे वीरवार",
        "फ्राइडे फ़्राइडे", "सैटरडे सैटर्डे सटरडे", "संडे सन्डे सण्डे इतवार")):
    WEEKDAYS.update(dict.fromkeys(_spellings.split(), _i))
_WEEKDAY_ALT = "|".join(sorted((re.escape(k) for k in WEEKDAYS), key=len, reverse=True))
_WEEKDAY_RE = re.compile(rf"(?:(this|next|coming|agle|अगले)\s+)?({_WEEKDAY_ALT})")

_INVALID = "That date is not valid. Please tell me another date."
_PASSED = "That date has passed. Which future date should I use?"
_NEED_MONTH = "Please tell me the date with the month."
_WHICH_DAY = "Which day would you like to come?"
_TWO_DAYS = "Which of those two days would you prefer?"

# "5 January" said in December means next year. "20 December" said on 23 December does not
# mean next December: a date that passed in the last three months is asked again.
_MAX_ROLL_AHEAD_DAYS = 275

# A day word inside a longer phrase: "कल चलेगा", "इस Saturday को", "tomorrow evening".
_DAY_WORDS = {"today": 0, "aaj": 0, "आज": 0, "tomorrow": 1, "kal": 1, "कल": 1,
              "parso": 2, "parson": 2, "परसों": 2, "परसो": 2,
              "टुडे": 0, "टुमारो": 1, "टुमॉरो": 1, "टुमोरो": 1}
_CLOCK_RE = re.compile(r"\d{1,2}:\d{2}|\d{1,2}\s*(?:बजे|baje|bje|a\.?m\.?|p\.?m\.?|o'?clock)")
# "not tomorrow" or "next week": too easy to guess wrong, so ask.
_UNSURE_RE = re.compile(r"\b(?:not|nahi|nahin|week|hafte|hafta)\b|नहीं|हफ्त|हफ़्त|सप्ताह")


def now_ist() -> datetime:
    return datetime.now(IST)


def _clean(value: str) -> str:
    return re.sub(r"\s+", " ", value.strip().lower())


def _year_from(text: str) -> int:
    year = int(text)
    return 2000 + year if year < 100 else year


def _build(day: int, month: int, year: int, *, explicit_year: bool, roll_year: bool,
           today: date) -> tuple[date | None, str | None]:
    """Build a date; a past date with no stated year rolls into next year when that is near."""
    try:
        resolved = date(year, month, day)
    except ValueError:
        return None, _INVALID
    if resolved < today:
        if explicit_year or not roll_year:
            return None, _PASSED
        try:
            resolved = date(year + 1, month, day)
        except ValueError:
            return None, _INVALID
        if (resolved - today).days > _MAX_ROLL_AHEAD_DAYS:
            return None, _PASSED
    return resolved, None


def _day_in_phrase(text: str, today: date) -> tuple[date | None, str | None]:
    """The one day a phrase names, however many other words surround it."""
    if _UNSURE_RE.search(text):
        return None, _WHICH_DAY
    rest = text.replace("day after tomorrow", " परसों ")
    rest = re.sub(r"डे आफ़?्?टर टु(?:मा|मॉ|मो)रो", " परसों ", rest)
    words = re.findall(r"[^\s?!.,;।]+", rest)
    found: set[date] = set()
    for index, word in enumerate(words):
        if word in _DAY_WORDS:
            found.add(today + timedelta(days=_DAY_WORDS[word]))
        elif word in WEEKDAYS:
            delta = (WEEKDAYS[word] - today.weekday()) % 7
            if delta == 0:
                if index == 0 or words[index - 1] not in {"next", "agle", "अगले"}:
                    return None, (f"Today is already {_WEEKDAY_NAMES[WEEKDAYS[word]]}. "
                                  "Do you mean today or next week? Please tell me the date.")
                delta = 7
            found.add(today + timedelta(days=delta))
    if len(found) > 1:
        return None, _TWO_DAYS
    numbers = [int(n) for n in re.findall(r"\d+", _CLOCK_RE.sub(" ", rest))]
    if not found:
        return None, _NEED_MONTH if numbers else _WHICH_DAY
    day = found.pop()
    # A small number is a time ("kal 3"); a different date number is a conflict.
    if any(n > 12 and n != day.day for n in numbers):
        return None, _NEED_MONTH
    return day, None


def _date_in_phrase(text: str, today: date) -> tuple[date | None, str | None] | None:
    """A day and month among other words ("25 december around 4 pm"); None when there is not exactly one."""
    if _UNSURE_RE.search(text):
        return None
    rest = _CLOCK_RE.sub(" ", text)
    words = re.findall(r"[^\s?!.,;।]+", rest)
    found = []
    for first, second in zip(words, words[1:]):
        number, month = (first, second) if first.isdigit() else (second, first)
        if number.isdigit() and len(number) <= 2 and month in MONTHS:
            found.append((int(number), MONTHS[month]))
    if len(found) != 1:
        return None
    year = re.search(r"\b(20\d\d)\b", rest)
    resolved, error = _build(found[0][0], found[0][1], int(year.group(1)) if year else today.year,
                             explicit_year=bool(year), roll_year=True, today=today)
    # "कल, 27 December": the two disagree, so ask.
    if resolved and any(w in _DAY_WORDS and today + timedelta(days=_DAY_WORDS[w]) != resolved for w in words):
        return None, _TWO_DAYS
    return resolved, error


def normalize_date(value: str, *, today: date | None = None,
                   context_month: int | None = None,
                   context_year: int | None = None) -> tuple[str | None, str | None]:
    """Return (YYYY-MM-DD, error). Error is a caller-safe clarification reason."""
    if not isinstance(value, str) or not value.strip():
        return None, "Please tell me the appointment date."
    today = today or now_ist().date()
    text = _clean(value)
    for filler in (" तारीख", " tareekh", " tarikh"):
        text = text.replace(filler, "")
    text = re.sub(r"\s+(ko|par|pe|को|पर|पे)$", "", text)
    text = re.sub(r"(?<=\d)(st|nd|rd|th)\b", "", text)  # 19th -> 19 (never touches 'august')
    text = _clean(re.sub(r"\b(the|of)\b|,", " ", text))

    resolved: date | None
    error: str | None = None

    iso = re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})(?:[t ].*)?", text)
    if iso:
        resolved, error = _build(int(iso.group(3)), int(iso.group(2)), int(iso.group(1)),
                                 explicit_year=True, roll_year=False, today=today)
    elif text in {"today", "aaj", "आज"}:
        resolved = today
    elif text in {"tomorrow", "kal", "कल"}:
        resolved = today + timedelta(days=1)
    elif text in {"day after tomorrow", "parson", "परसों"}:
        resolved = today + timedelta(days=2)
    elif _WEEKDAY_RE.fullmatch(text):
        qualifier, name = _WEEKDAY_RE.fullmatch(text).groups()
        target = WEEKDAYS[name]
        delta = (target - today.weekday()) % 7
        if delta == 0:
            if qualifier in {"next", "agle", "अगले"}:
                delta = 7
            else:
                return None, (f"Today is already {_WEEKDAY_NAMES[target]}. "
                              "Do you mean today or next week? Please tell me the date.")
        resolved = today + timedelta(days=delta)
    else:
        resolved = None
        numeric_only = re.fullmatch(r"(\d{1,2})", text)
        slashed = re.fullmatch(r"(\d{1,2})[/\-.](\d{1,2})(?:[/\-.](\d{2,4}))?", text)
        day_month = re.fullmatch(r"(\d{1,2})\s+(\S+)(?:\s+(\d{4}))?", text)
        month_day = re.fullmatch(r"(\S+)\s+(\d{1,2})(?:\s+(\d{4}))?", text)
        if numeric_only:
            month = context_month
            if not month:
                return None, _NEED_MONTH
            resolved, error = _build(int(numeric_only.group(1)), month,
                                     context_year or today.year,
                                     explicit_year=False, roll_year=False, today=today)
        elif slashed:
            day, month, year_text = int(slashed.group(1)), int(slashed.group(2)), slashed.group(3)
            resolved, error = _build(day, month, _year_from(year_text) if year_text else today.year,
                                     explicit_year=bool(year_text), roll_year=True, today=today)
        elif day_month and MONTHS.get(day_month.group(2)):
            year_text = day_month.group(3)
            resolved, error = _build(int(day_month.group(1)), MONTHS[day_month.group(2)],
                                     int(year_text) if year_text else today.year,
                                     explicit_year=bool(year_text), roll_year=True, today=today)
        elif month_day and MONTHS.get(month_day.group(1)):
            year_text = month_day.group(3)
            resolved, error = _build(int(month_day.group(2)), MONTHS[month_day.group(1)],
                                     int(year_text) if year_text else today.year,
                                     explicit_year=bool(year_text), roll_year=True, today=today)
        else:
            resolved, error = _date_in_phrase(text, today) or _day_in_phrase(text, today)

    if error or resolved is None:
        return None, error or _NEED_MONTH
    return resolved.isoformat(), None


def spoken_day(day: date, now: datetime) -> str:
    """How a receptionist would name a near date ("tomorrow / कल"); "" for any other date."""
    ahead = (day - now.date()).days
    words = {0: "today / आज", 1: "tomorrow / कल", 2: "day after tomorrow / परसों"}.get(ahead, "")
    # Just after midnight "kal" is easy to get wrong, so the weekday is said with it.
    if words and ahead and now.hour < 5:
        words = f"{words}, {day:%A}"
    return words
