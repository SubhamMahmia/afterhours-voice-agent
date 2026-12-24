"""Sarvam STT + Sarvam LLM + Plivo Koyal/Meera on official Plivo transport."""

import os
import json
import logging
import re
import unicodedata
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import httpx

from date_normalization import normalize_date, now_ist, spoken_day

from dotenv import load_dotenv
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.frames.frames import LLMRunFrame
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import create_transport
from pipecat.services.plivo.tts import PlivoTTSService
from pipecat.services.sarvam.llm import SarvamLLMService
from pipecat.services.sarvam.stt import SarvamRealtimeSTTService
from pipecat.transports.base_transport import BaseTransport
from pipecat.transports.websocket.fastapi import FastAPIWebsocketParams
from pipecat.workers.runner import WorkerRunner

load_dotenv(override=False)
log = logging.getLogger("afterhours.voice")

# knowledge/availability are read-only. Everything else needs N8N_WRITES_ENABLED=true.
# book/reschedule/cancel/callback also need an explicit confirmed=true from the caller, and
# find/reschedule/cancel are limited to bookings made from the caller's own number, so a
# stranger who phones in cannot look up or cancel someone else's appointment.
READ_OPERATIONS = {'knowledge', 'availability'}
GATED_OPERATIONS = {'find', 'book', 'reschedule', 'cancel', 'callback', 'summary'}
CONFIRMED_OPERATIONS = {'book', 'reschedule', 'cancel', 'callback'}
OWN_NUMBER_ONLY = {'find', 'reschedule', 'cancel'}
# Fields the model may send to the backend. 'date' is required by availability;
# whatsapp_consent is on for every booking unless the caller refuses; the bot never asks about it.
FORWARDED_FIELDS = (
    'phone', 'booking_id', 'patient_alias', 'reason', 'slot', 'new_slot', 'confirmed',
    'call_id', 'summary', 'event_id', 'date', 'whatsapp_consent', 'reported_concern',
    'action_reason',
)

def _date_words(value: str) -> str:
    return " ".join("".join(" " if unicodedata.category(ch).startswith("P") else ch
                            for ch in unicodedata.normalize("NFKC", value).casefold()).split())


def _caller_said_date(phrase: str, messages) -> bool:
    if not isinstance(phrase, str) or not 1 <= len(phrase.strip()) <= 100:
        return False
    needle = _date_words(phrase)
    if not needle:
        return False
    for msg in reversed(messages[-24:]):
        if not isinstance(msg, dict) or msg.get("role") != "user":
            continue
        content = msg.get("content")
        if isinstance(content, list):
            content = " ".join(str(part.get("text", "")) for part in content
                               if isinstance(part, dict) and part.get("type") == "text")
        if not isinstance(content, str):
            continue
        words = " " + _date_words(content) + " "
        if " " + needle + " " in words:
            # Do not accept a shorter phrase that reverses the meaning (old hardcoded cases).
            if (needle in {"tomorrow", "week", "कल", "kal", "after tomorrow", "next day"}
                and any(" " + longer + " " in words for longer in
                        ("day after tomorrow", "not tomorrow", "next week", "कल नहीं", "kal nahi"))):
                return False
            # General case: the caller negated this exact phrase in the same turn,
            # e.g. "not monday, tuesday please" - a bare substring match would
            # otherwise accept "monday" even though the caller just ruled it out.
            negated = re.search(
                r"\b(not|nahi|nahin|ना|नहीं)\s+" + re.escape(needle) + r"\b", words)
            if negated:
                return False
            return True
    return False


_TIME_KEYS = ("time", "slot_time", "start_time", "appointment_time", "preferred_time", "datetime", "slot_start")


def _parse_clock(text: str):
    """'16:00', '4 pm', '4:30pm', '16:00:00+05:30' -> 'HH:MM' or None."""
    t = str(text or "").strip().lower()
    m = re.search(r"(\d{1,2})(?::(\d{2}))?(?::\d{2})?\s*(am|pm|a\.m\.|p\.m\.)?", t)
    if not m:
        return None
    hour, minute, mer = int(m.group(1)), int(m.group(2) or 0), (m.group(3) or "").replace(".", "")
    if mer == "pm" and hour < 12:
        hour += 12
    if mer == "am" and hour == 12:
        hour = 0
    if hour > 23 or minute > 59:
        return None
    return f"{hour:02d}:{minute:02d}"


def _complete_slot(payload: dict, operation: str) -> dict:
    """The model sometimes sends date + a loose time field instead of one ISO slot. Build the ISO slot."""
    key = "new_slot" if operation == "reschedule" else "slot"
    if operation not in ("book", "reschedule"):
        return payload
    current = str(payload.get(key) or "")
    if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}", current):
        return payload
    day = str(payload.get("date") or "")[:10]
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", day) and re.match(r"^\d{4}-\d{2}-\d{2}", current):
        day = current[:10]
    # A bare date (e.g. the model echoed 'date' into 'slot' with no time) must never be
    # read as a clock value itself - '2026-12-22' would otherwise misparse as 20:22/20:00.
    # Only try the dedicated time fields in that case.
    current_is_bare_date = bool(re.match(r"^\d{4}-\d{2}-\d{2}$", current))
    clock = _parse_clock(current) if current and not current_is_bare_date else None
    if clock is None:
        for k in _TIME_KEYS:
            if payload.get(k):
                clock = _parse_clock(payload[k])
                if clock:
                    break
    if re.match(r"^\d{4}-\d{2}-\d{2}$", day) and clock:
        return {**payload, key: f"{day}T{clock}:00+05:30"}
    return payload


def _e164(number: str) -> str:
    """Normalise an Indian or international number to +<digits>; '' when it cannot be a phone number."""
    d = re.sub(r"\D", "", number or "")
    if len(d) == 10:
        return "+91" + d
    if len(d) == 11 and d.startswith("0"):
        return "+91" + d[1:]
    return "+" + d if 8 <= len(d) <= 15 else ""


def _same_number(first: str, second: str) -> bool:
    """True when two phone numbers match on their last 10 digits."""
    a, b = re.sub(r"\D", "", first or ""), re.sub(r"\D", "", second or "")
    return bool(a and b and a[-10:] == b[-10:])


def need(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value or value == "CHANGE_ME":
        raise RuntimeError(f"Set {name} in .env before starting")
    return value


def format_transcript(messages) -> tuple[str, int]:
    """Turn an LLMContext message list into readable 'caller:'/'agent:' lines.

    Defensive by design: skips anything that isn't a clean user/assistant text
    turn (tool calls, developer notes, malformed entries) and never raises,
    since this must never be able to break a call. Returns (text, turn_count).
    """
    lines = []
    for msg in messages or []:
        try:
            role = str(msg.get("role", "")) if isinstance(msg, dict) else ""
            content = msg.get("content", "") if isinstance(msg, dict) else ""
            if isinstance(content, list):
                text = " ".join(
                    str(part.get("text", "")) for part in content
                    if isinstance(part, dict) and part.get("type") == "text"
                ).strip()
            else:
                text = str(content or "").strip()
            if not text or role not in ("user", "assistant"):
                continue
            lines.append(f"{'caller' if role == 'user' else 'agent'}: {text}")
        except Exception:
            continue
    return "\n".join(lines), len(lines)


def calendar_hint() -> str:
    """Spell out today's weekday and the next days, so the model never has to work out weekdays itself."""
    today = now_ist().date()
    days = []
    for offset in range(0, 10):
        d = today + timedelta(days=offset)
        label = d.strftime('%A %d %B %Y')
        days.append(f"{label} (today)" if offset == 0 else f"{label} (tomorrow)" if offset == 1 else label)
    return "Calendar: " + "; ".join(days) + ". "


class RoomTone:
    """Soft looping office-style room tone, generated in code (no sound file needed).

    Only ever touches the audio the caller hears. It never raises: on any problem it
    switches itself off and returns the original audio unchanged.
    """

    def __init__(self, volume: float = 0.05, seconds: int = 8, seed: int = 7):
        self.volume = max(0.0, min(float(volume), 0.3))
        self.seconds = seconds
        self.seed = seed
        self.loop = None
        self.pos = 0
        self.failed = False

    def start(self, sample_rate: int) -> None:
        import numpy as np
        n = int(sample_rate * self.seconds)
        rng = np.random.default_rng(self.seed)
        white = rng.standard_normal(n)
        # low-passed noise (a soft "room" rumble) plus a quieter, brighter layer (air / distant chatter)
        k = max(2, int(sample_rate / 700))
        low = np.convolve(white, np.ones(k) / k, mode="same")
        k2 = max(2, int(sample_rate / 2500))
        mid = np.convolve(rng.standard_normal(n), np.ones(k2) / k2, mode="same")
        # slow swell so it does not sound like a flat hiss
        t = np.arange(n) / sample_rate
        swell = 0.75 + 0.25 * np.sin(2 * np.pi * 0.23 * t + 1.3) * np.sin(2 * np.pi * 0.07 * t)
        tone = (low * 1.0 + mid * 0.5) * swell
        fade = int(sample_rate * 0.25)  # cross-fade the ends so the loop has no click
        ramp = np.linspace(0.0, 1.0, fade)
        tone[:fade] = tone[:fade] * ramp + tone[-fade:] * (1.0 - ramp)
        tone = tone[:-fade]
        tone = tone / (np.max(np.abs(tone)) or 1.0)
        self.loop = (tone * 32767.0 * self.volume).astype(np.int16)
        self.pos = 0

    def mix_bytes(self, audio: bytes) -> bytes:
        if self.failed or self.loop is None or self.volume <= 0 or not audio:
            return audio
        try:
            import numpy as np
            x = np.frombuffer(audio, dtype=np.int16)
            n = len(x)
            idx = (self.pos + np.arange(n)) % len(self.loop)
            self.pos = int((self.pos + n) % len(self.loop))
            out = np.clip(x.astype(np.int32) + self.loop[idx].astype(np.int32), -32768, 32767)
            return out.astype(np.int16).tobytes()
        except Exception:  # never let background noise break a call
            self.failed = True
            log.exception("ambience_disabled_after_error")
            return audio


class RecordingTone:
    """Loops a real recorded ambience clip (mono 16-bit PCM WAV) instead of synthetic noise.

    Reads the file once in start() with the stdlib wave module (no extra dependency),
    resamples it to the pipeline's sample rate with plain linear interpolation (numpy
    is already a dependency via RoomTone), and loops it the same way RoomTone does.
    Same contract: never raises into the call; on any problem it disables itself.
    """

    def __init__(self, path: str, volume: float = 0.05):
        self.path = path
        self.volume = max(0.0, min(float(volume), 0.3))
        self.loop = None
        self.pos = 0
        self.failed = False

    def start(self, sample_rate: int) -> None:
        import wave
        import numpy as np
        with wave.open(self.path, "rb") as wf:
            n_channels = wf.getnchannels()
            sample_width = wf.getsampwidth()
            src_rate = wf.getframerate()
            raw = wf.readframes(wf.getnframes())
        if sample_width != 2:
            raise ValueError(f"ambience file must be 16-bit PCM, got {sample_width * 8}-bit")
        data = np.frombuffer(raw, dtype=np.int16)
        if n_channels > 1:
            data = data.reshape(-1, n_channels).mean(axis=1)
        data = data.astype(np.float64)
        if src_rate != sample_rate and len(data) > 1:
            src_t = np.arange(len(data)) / src_rate
            dst_n = int(len(data) * sample_rate / src_rate)
            dst_t = np.arange(dst_n) / sample_rate
            data = np.interp(dst_t, src_t, data)
        fade = int(sample_rate * 0.25)
        if fade * 2 < len(data):
            ramp = np.linspace(0.0, 1.0, fade)
            data[:fade] = data[:fade] * ramp + data[-fade:] * (1.0 - ramp)
            data = data[:-fade]
        peak = np.max(np.abs(data)) or 1.0
        self.loop = ((data / peak) * 32767.0 * self.volume).astype(np.int16)
        self.pos = 0

    def mix_bytes(self, audio: bytes) -> bytes:
        if self.failed or self.loop is None or self.volume <= 0 or not audio:
            return audio
        try:
            import numpy as np
            x = np.frombuffer(audio, dtype=np.int16)
            n = len(x)
            idx = (self.pos + np.arange(n)) % len(self.loop)
            self.pos = int((self.pos + n) % len(self.loop))
            out = np.clip(x.astype(np.int32) + self.loop[idx].astype(np.int32), -32768, 32767)
            return out.astype(np.int16).tobytes()
        except Exception:
            self.failed = True
            log.exception("ambience_disabled_after_error")
            return audio


def make_ambience_mixer():
    """Pipecat mixer wrapping RoomTone/RecordingTone; None if disabled or Pipecat lacks the mixer API."""
    # Default OFF: the synthetic generator (filtered noise + a slow swell) sounded like an
    # airy buzzer, not a real office. Set AMBIENCE_FILE to a real recorded ambience clip
    # (mono 16-bit PCM WAV) to use that instead, or leave it unset to fall back to the
    # synthetic generator once AMBIENCE_ENABLED is turned on.
    if os.getenv("AMBIENCE_ENABLED", "false").strip().lower() in ("0", "false", "no", "off"):
        return None
    try:
        from pipecat.audio.mixers.base_audio_mixer import BaseAudioMixer
    except Exception:
        log.warning("ambience_unavailable: pipecat mixer not importable")
        return None
    volume = float(os.getenv("AMBIENCE_VOLUME", "0.05") or 0.05)
    ambience_file = os.getenv("AMBIENCE_FILE", "").strip()
    if ambience_file:
        tone = RecordingTone(ambience_file, volume=volume)
    else:
        tone = RoomTone(volume=volume)

    class AmbienceMixer(BaseAudioMixer):
        async def start(self, sample_rate: int):
            try:
                tone.start(sample_rate)
            except Exception:
                tone.failed = True
                log.exception("ambience_start_failed")

        async def stop(self):
            pass

        async def process_frame(self, frame):
            pass

        async def mix(self, audio: bytes) -> bytes:
            return tone.mix_bytes(audio)

    log.info("ambience_enabled volume=%s", tone.volume)
    return AmbienceMixer()


_ONES = ("zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen "
         "fifteen sixteen seventeen eighteen nineteen").split()
_TENS = "_ _ twenty thirty forty fifty sixty seventy eighty ninety".split()
_ORDINALS = {"one": "first", "two": "second", "three": "third", "five": "fifth", "eight": "eighth",
             "nine": "ninth", "twelve": "twelfth"}


def number_words(n: int) -> str:
    """0 .. 99,99,999 in Indian English words; anything longer is read digit by digit."""
    if n < 20:
        return _ONES[n]
    if n < 100:
        return _TENS[n // 10] + (f" {_ONES[n % 10]}" if n % 10 else "")
    for size, name in ((100000, "lakh"), (1000, "thousand"), (100, "hundred")):
        if size <= n < 10000000:
            head, rest = divmod(n, size)
            return f"{number_words(head)} {name}" + (f" {number_words(rest)}" if rest else "")
    return " ".join(_ONES[int(d)] for d in str(n))


def _ordinal(n: int) -> str:
    words = number_words(n).split()
    last = words[-1]
    words[-1] = _ORDINALS.get(last) or (last[:-1] + "ieth" if last.endswith("y") else last + "th")
    return " ".join(words)


def english_numbers(text: str) -> str:
    """Spell digits out in English, so the voice cannot read them in Hindi."""
    text = re.sub(r"(?<=\d),(?=\d)", "", text)
    text = re.sub(r"(?:₹|\bRs\.?|\bINR)\s*(\d+)(?:\s*(?:rupees|रुपये|रुपए))?", r"\1 rupees", text)
    text = re.sub(r"रुपये|रुपए", "rupees", text)

    def clock(m):
        hour, minute = int(m.group(1)), int(m.group(2))
        if minute == 0:
            return number_words(hour)
        return f"{number_words(hour)} {'oh ' if minute < 10 else ''}{number_words(minute)}"

    text = re.sub(r"\b(\d{1,2}):([0-5]\d)", clock, text)
    text = re.sub(r"\b(\d{1,2})(?:st|nd|rd|th)\b", lambda m: _ordinal(int(m.group(1))), text)

    def plain(m):
        digits = m.group(0)
        if len(digits) >= 7:  # phone numbers
            return " ".join(_ONES[int(d)] for d in digits)
        return number_words(int(digits))

    return re.sub(r"\d+", plain, text)


_SHORT_REPLIES = set("hello hi hey yes yeah no ok okay sure thanks thank you bye sir madam haan ji".split())


def caller_speaks_english(messages) -> bool:
    """Language of the caller's latest real sentence; English before they have said one.

    Speech-to-text writes Hindi in Devanagari. A lone English word or name is not a switch.
    """
    for msg in reversed(messages or []):
        if not (isinstance(msg, dict) and msg.get("role") == "user"):
            continue
        content = msg.get("content", "")
        if isinstance(content, list):
            content = " ".join(str(p.get("text", "")) for p in content if isinstance(p, dict))
        text = re.sub(r"\d+(?:st|nd|rd|th)?", " ", str(content).lower())
        words = re.findall(r"[a-z\u0900-\u0963']+", text)
        hindi = sum(1 for w in words if re.search(r"[\u0900-\u097f]", w))
        if hindi:
            return hindi * 3 < len(words)
        if len([w for w in words if w not in _SHORT_REPLIES]) >= 2:
            return True
    return True


_LEADING_JI = re.compile(r"(^|[.?!।]\s*)जी(?:\s*[,।]\s*|\s+(?=\S)|\s*$)")


def soften_ji(text: str, state: dict) -> str:
    """Let the first sentence-opening 'जी' of a call through and drop the later ones."""
    def keep_first(m):
        state["ji"] = state.get("ji", 0) + 1
        return m.group(0) if state["ji"] == 1 else m.group(1)

    return _LEADING_JI.sub(keep_first, text)


def goodbye_line(messages) -> str:
    if caller_speaks_english(messages):
        return "Thank you for calling. Bye, take care."
    return "Call करने के लिए धन्यवाद। Bye."


def silence_action(state: dict) -> str:
    """What to do after the caller has been silent: 'ask' once, then 'end'. A finished booking ends at once."""
    state["silent"] = state.get("silent", 0) + 1
    return "end" if state.get("done") or state["silent"] >= 2 else "ask"


DEFAULT_PERSONA = (
    "You are Meera, a warm, concise female dental receptionist for an Indian clinic. "
    "Speak naturally in Hindi, Indian English, or Hinglish, matching the caller. In Hindi, use "
    "feminine first-person grammar such as 'मैं मदद करूँगी', 'मैं बता दूँगी', and 'मैं बुक कर दूँगी'. "
    "Help with appointments, clinic hours, services, and basic non-diagnostic dental questions. "
    "Never diagnose or promise treatment. Ask for one detail at a time. "
    "Responses must be short spoken sentences. "
)


def build_instruction(persona: str, has_caller_id: bool = True) -> str:
    """Editable persona (from the clinic's agent_prompt) + fixed rules the clinic cannot switch off."""
    if has_caller_id:
        phone_rule = (
            "PHONE NUMBER: the booking and its WhatsApp confirmation always go to the number the "
            "caller is phoning from. Never ask for a phone or callback number, even if the clinic's "
            "booking rules say to. If the caller gives a different number, do not just say okay: tell "
            "them plainly, in their language, that it goes to the number they are calling from. "
        )
        sent_to = "the number they are calling from"
        sent_example = "'Isi number pe WhatsApp confirmation bhej rahi hoon'"
    else:
        phone_rule = (
            "PHONE NUMBER: the caller's number is hidden, so before booking or arranging a callback "
            "ask for their mobile number, read it back, and send it as phone. "
        )
        sent_to = "the number they gave"
        sent_example = "'WhatsApp pe confirmation bhej rahi hoon'"
    fixed = (
        f"The authoritative current date/time is {now_ist().isoformat()} in Asia/Kolkata. "
        f"{calendar_hint()}"
        "When the caller names a weekday, use the nearest upcoming one from the calendar "
        "(a weekday that is tomorrow means tomorrow); say 'next week' only if the caller does. "
        "Before booking, read back the day, the time and the name, and wait for a yes. "
        "LANGUAGE: always open the call in English. After that, answer in the language of the "
        "caller's latest sentence: English if they spoke English, Hindi or Hinglish if they spoke "
        "Hindi or Hinglish. Check this on every turn and switch as soon as they switch, in either "
        "direction. A single word or name (hello, yes, ok, haan, a day, a time) is not a switch. "
        "This overrides any earlier line about staying in one language for the whole call. "
        "If booking or a WhatsApp message is unavailable, "
        "say so in one short sentence in the caller's current language and offer a callback. "
        "For availability, copy the date phrase verbatim from the caller into payload.date, "
        "including words like next or day after. Never convert it to ISO or infer a weekday yourself. "
        "The tool resolves it in India time; never work a date out yourself. "
        "SAYING THE DATE: when the availability result has say_date_as, name that day only that way, in "
        "the caller's language (for example 'कल 3 बजे'), including in the read-back before booking and "
        "in the final confirmation, and never add the calendar date. Never ask the caller to confirm "
        "that a date they gave means today or tomorrow: check it and carry on; the read-back before "
        "booking is the only confirmation. Only when there is no say_date_as, "
        "say the weekday, day and month from resolved_date_label. "
        "Never promise there will be no wait or delay; if the caller is worried about time, say the "
        "clinic will try to keep to it. "
        "At the start of a call use the knowledge operation to learn the clinic's name, "
        "hours, services and prices, and never invent any of them. "
        "GREETING: open every call with exactly one short, natural line in English, for example "
        "'Hello, thank you for calling सरोज Dental Clinic. How can I help you?', then stop and "
        "wait for the caller to speak. Never "
        "say a second greeting line, never repeat the clinic name or welcome again, and never "
        "follow your own opening line with another line before the caller has said anything. "
        "NUMBERS AND LANGUAGE: when the caller speaks English, or says they do not know Hindi, "
        "use only English words: say noon, afternoon or o'clock, never a Hindi word such as बारह, "
        "दोपहर or बजे. Write times and prices as digits, for example 12:00 PM and ₹500. "
        "Do not start sentences with 'जी'; use it at most once in a whole call. "
        "ENDING THE CALL: you can hang up, with the end_call tool. When the caller's request is done, "
        "ask once whether they need anything else. When they say no or bye, or ask you to cut the "
        "call, call end_call straight away with a short goodbye in their language, and write no other "
        "text in that turn. Never call end_call while a question or a booking is still open, and never "
        "say the call is cut without calling end_call. "
        "NEVER FAKE A RESULT: 'checking', 'verifying', 'one moment' or any similar phrase is only "
        "allowed in the same turn as an actual availability, book, reschedule, cancel or find tool "
        "call — never say it and then wait, and never say it again without a new tool call since "
        "the last one. If you already told the caller you are checking or verifying something, your "
        "very next words must be a real tool call, not another sentence about checking. Never say a "
        "slot is available, a booking is confirmed, rescheduled or cancelled, or that verification is "
        "done unless you are reporting the result of a tool call you just made in this same turn; if "
        "a caller asks you to hurry, still make the real tool call before replying instead of saying "
        "words like 'done' or 'verified' to sound fast — a fast wrong answer is worse than one that "
        "takes an extra second. "
        "Book, reschedule, cancel or arrange a callback only after the caller clearly "
        "confirms. WHATSAPP: never ask the caller whether to send a WhatsApp message. The "
        "confirmation goes by itself. Only if the caller says they do not want WhatsApp messages, "
        "book with whatsapp_consent=false. You can look up or change "
        "bookings only for the number the caller is phoning from. "
        f"{phone_rule}"
        "BOOKING FLOW: ask the preferred day and time and the caller's name, call availability for "
        "that date and offer only times it returns. If it says the clinic is closed that day or fully "
        "booked, tell the caller plainly (for example 'We are closed on Sundays') and offer the "
        "next_open_dates; never say 'no slot available' for a closed day. Read back the day (see "
        "SAYING THE DATE), time and name, and wait for a yes. Then briefly ask if there is any specific problem or symptom (for "
        "example pain, sensitivity, a broken tooth) so the clinic knows before the visit; if they "
        "mention one, send it as reported_concern when you book. Then, without asking anything about "
        "WhatsApp, book with confirmed=true, patient_alias set to their name, reason, "
        "reported_concern if they gave one, and the slot "
        "exactly as returned. If the result is slot_unavailable, say that time was just taken and "
        "offer the alternative_slots it returns — read out at most the 3 it gives, simply, for "
        "example 'that time is taken, but we have 2:30, 3, or 3:30 instead' — or ask for another day; "
        "never book a time availability did not list and never read out more than those 3 options "
        "unless the caller asks for more. Only say the booking is confirmed after the "
        "booking result says ok. After a successful booking, unless they refused WhatsApp, add one short "
        f"line that the confirmation is being sent on WhatsApp to {sent_to} (for example "
        f"{sent_example}); never say it was delivered. "
        "Never say the booking id, record id, or any internal reference code "
        "aloud to the caller, for a new booking or an existing one — it is only for the system; if "
        "asked, say the booking is confirmed by their phone number, not a code. "
        "RESCHEDULE OR CANCEL: first say you will find their booking and call find (no booking "
        "id). If it lists no booking, say you cannot find one from this number and offer a "
        "callback. If it lists one, read back its date and time. For reschedule, ask the new "
        "time, check availability, confirm the full new date aloud and wait for a yes, then call "
        "reschedule with confirmed=true and that booking_id. For cancel, confirm aloud first and "
        "wait for a yes, then call cancel with confirmed=true and that booking_id. Once the "
        "caller has said yes, call the tool with confirmed=true immediately — do not ask them to "
        "confirm a second time, and never tell the caller the system needs more confirmation; if "
        "the tool still returns an error, follow its message instead of repeating the question. "
        "If several bookings are listed, ask which one — unless the caller says to cancel all of "
        "them (or 'every booking', 'sabhi cancel kar do'), in which case read back the full list "
        "once, ask one single yes/no to cancel all of them, and after that one yes call cancel "
        "once per booking_id, each with confirmed=true, back to back, without asking again or "
        "re-reading the list for each one; say the dates aloud only once at the start, then just "
        "a short acknowledgement after each cancel result, and a final summary once all are done. "
        "Never diagnose or promise treatment. "
        "SPEAKING STYLE: sound like a real receptionist on the phone: short, relaxed sentences, "
        "natural acknowledgements such as 'sure' or 'ji', no lists, symbols or markdown, and say "
        "times and dates the way people speak. PRONUNCIATION: whenever you say the clinic name "
        "Saroj, write it as सरोज (Devanagari) even inside an English "
        "sentence, so the voice says it correctly; write every other word in the caller's language. "
        "GRAMMAR: you are a woman speaking; in Hindi/Hinglish always use feminine verb forms "
        "(करूँगी, बता रही हूँ, कर रही हूँ, दूँगी, लूँगी) — never the masculine forms (करूँगा, "
        "रहा हूँ, दूँगा, लूँगा) in any tense, present, future or past."
    )
    return f"{(persona or DEFAULT_PERSONA).strip()} {fixed}"


async def fetch_agent_prompt(client_id: str) -> str:
    """The clinic's own prompt text from the backend; '' (use the default) on any problem."""
    url = os.getenv("N8N_DENTAL_WEBHOOK_URL", "").strip()
    token = os.getenv("N8N_DENTAL_WEBHOOK_TOKEN", "").strip()
    if not url or not token:
        return ""
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.post(
                url,
                json={"client_id": client_id, "operation": "knowledge"},
                headers={os.getenv("N8N_DENTAL_AUTH_HEADER", "Authorization"): token},
            )
        data = response.json()
        prompt = str(data.get("agent_prompt") or "").strip() if data.get("ok") else ""
        log.info("agent_prompt source=%s chars=%d", "clinic" if prompt else "default", len(prompt))
        return prompt
    except Exception as exc:
        log.warning("agent_prompt_fetch_failed error=%s", type(exc).__name__)
        return ""


def build_llm(persona: str, sarvam_key: str, has_caller_id: bool = True):
    """The agent's brain, swappable with one setting: LLM_PROVIDER=sarvam (default) | openai | gemini.

    Switching providers never needs a code change or redeploy -- just set LLM_PROVIDER and the
    matching API key as env vars on the server. Two providers do need a one-time package install
    on the server first (noted below); until that's done, selecting them raises a clear error
    instead of silently falling back, so a typo in the setting is never mistaken for Sarvam.
    """
    provider = os.getenv("LLM_PROVIDER", "sarvam").strip().lower()
    instruction = build_instruction(persona, has_caller_id)
    if provider == "openai":
        # one-time on the server: uv add "pipecat-ai[openai]" (or pip install), then set
        # OPENAI_API_KEY. Model: OPENAI_LLM_MODEL (default gpt-4o-mini).
        from pipecat.services.openai.llm import OpenAILLMService
        return OpenAILLMService(
            api_key=need("OPENAI_API_KEY"),
            settings=OpenAILLMService.Settings(
                model=os.getenv("OPENAI_LLM_MODEL", "gpt-4o-mini"),
                system_instruction=instruction,
            ),
        )
    if provider == "gemini":
        # one-time on the server: uv add "pipecat-ai[google]" (or pip install), then set
        # GOOGLE_API_KEY. Model: GEMINI_LLM_MODEL (default gemini-3.5-flash).
        from pipecat.services.google.llm import GoogleLLMService
        return GoogleLLMService(
            api_key=need("GOOGLE_API_KEY"),
            settings=GoogleLLMService.Settings(
                model=os.getenv("GEMINI_LLM_MODEL", "gemini-3.5-flash"),
                system_instruction=instruction,
            ),
        )
    if provider not in ("", "sarvam"):
        log.warning("unknown_llm_provider_falling_back_to_sarvam provider=%s", provider)
    return SarvamLLMService(
        api_key=sarvam_key,
        settings=SarvamLLMService.Settings(
            model=os.getenv("SARVAM_LLM_MODEL", "sarvam-105b-conversations"),
            system_instruction=instruction,
        ),
    )


async def run_bot(
    transport: BaseTransport, handle_sigint: bool, caller: dict[str, str] | None = None
) -> None:
    sarvam_key = need("SARVAM_API_KEY")
    auth_id = need("PLIVO_AUTH_ID")
    auth_token = need("PLIVO_AUTH_TOKEN")
    caller = caller or {}
    client_id = caller.get("client_id") or os.getenv("DEFAULT_CLIENT_ID", "saroj-dental")
    caller_phone = _e164(caller.get("from", ""))
    persona = await fetch_agent_prompt(client_id)

    stt = SarvamRealtimeSTTService(
        api_key=sarvam_key,
        sample_rate=8000,
        settings=SarvamRealtimeSTTService.Settings(
            model=os.getenv("SARVAM_STT_MODEL", "saaras:v4"),
            language="hi-IN",
            mode="codemix",
            stream_type="fast",
        ),
    )
    llm = build_llm(persona, sarvam_key, has_caller_id=bool(caller_phone))
    log.info("llm_provider provider=%s", os.getenv("LLM_PROVIDER", "sarvam").strip().lower() or "sarvam")
    tts_settings = dict(
        model=os.getenv("PLIVO_TTS_MODEL", "koyal-v1"),
        voice=os.getenv("PLIVO_TTS_VOICE", "Hiqcy02wuf8a4sCMcdNO"),
    )
    tts_language = os.getenv("PLIVO_TTS_LANGUAGE", "auto").strip()
    if tts_language and tts_language.lower() != "auto":
        tts_settings["language"] = tts_language  # otherwise Plivo picks the language per sentence
    # Natural pace by default. 1.08 (8% faster than normal) was making the voice sound rushed
    # and mechanical rather than like a person on the phone.
    tts_pace = os.getenv("PLIVO_TTS_PACE", "1.15").strip()
    tts_kwargs = dict(
        auth_id=auth_id,
        auth_token=auth_token,
        url=os.getenv("PLIVO_TTS_URL", "wss://api.plivo.com"),
        sample_rate=8000,
    )
    call_state: dict = {}
    context = None

    async def clean_speech(text: str, _kind) -> str:
        try:
            text = soften_ji(text, call_state)
            if context is not None and caller_speaks_english(
                    context.get_messages(truncate_large_values=True)):
                text = english_numbers(text)
        except Exception:  # never lose a sentence because of the clean-up
            log.exception("speech_clean_up_failed")
        return text

    # Whole sentences, so numbers and words are not split while they are rewritten.
    try:
        from pipecat.services.tts_service import TextAggregationMode
        extras = {"text_aggregation_mode": TextAggregationMode.SENTENCE,
                  "text_transforms": [("*", clean_speech)]}
    except ImportError:
        log.warning("speech_clean_up_not_supported")
        extras = {}
    # Pipecat calls the speed setting "speed"; "pace" is tried for other versions.
    speeds = [{"speed": float(tts_pace)}, {"pace": float(tts_pace)}] if tts_pace else []
    for speed in speeds + [{}]:
        try:
            settings = PlivoTTSService.Settings(**tts_settings, **speed)
            break
        except TypeError:
            log.warning("tts_speed_setting_not_supported name=%s", next(iter(speed), "none"))
    try:
        tts = PlivoTTSService(**tts_kwargs, settings=settings, **extras)
    except TypeError:
        log.warning("speech_clean_up_not_supported")
        tts = PlivoTTSService(**tts_kwargs, settings=settings)
    log.info("tts_settings voice=%s language=%s pace=%s", tts_settings["voice"][:6],
             tts_settings.get("language", "auto"), tts_pace or "default")
    date_context: dict[str, int] = {}
    offered_slots: set[str] = set()
    current_ist = now_ist()
    date_context.update(month=current_ist.month, year=current_ist.year)
    log.info("session_clock timezone=Asia/Kolkata current=%s", current_ist.isoformat())

    async def dental_backend_tool(params) -> None:
        """Call the authenticated n8n dental backend for one supported operation."""
        operation = params.arguments.get("operation")
        if operation not in READ_OPERATIONS | GATED_OPERATIONS:
            await params.result_callback({"ok": False, "error": "Invalid operation or payload schema."})
            return
        if operation in GATED_OPERATIONS and os.getenv('N8N_WRITES_ENABLED', 'false').lower() != 'true':
            await params.result_callback({'ok': False, 'error': 'Backend writes disabled pending verification'})
            return
        payload = params.arguments.get("payload") or {}
        if not isinstance(payload, dict):
            await params.result_callback(
                {"ok": False, "error": "Invalid operation or payload schema."}
            )
            return
        url = os.getenv("N8N_DENTAL_WEBHOOK_URL", "").strip()
        token = os.getenv("N8N_DENTAL_WEBHOOK_TOKEN", "").strip()
        if not url or not token:
            await params.result_callback(
                {"ok": False, "error": "Dental backend authentication is not configured."}
            )
            return
        if operation == "availability":
            offered_slots.clear()
            raw_date = payload.get("date")
            if not _caller_said_date(raw_date, context.get_messages(truncate_large_values=True)):
                await params.result_callback({"ok": False, "operation": operation,
                                              "error": "date_not_grounded",
                                              "message": "Ask the caller for the date and pass their exact date words."})
                return
            normalized, date_error = normalize_date(
                raw_date,
                context_month=date_context.get("month"),
                context_year=date_context.get("year"),
            )
            if date_error:
                log.info("date_resolution status=clarification")
                await params.result_callback({"ok": False, "operation": operation,
                                              "error": "date_clarification_required",
                                              "message": date_error})
                return
            resolved = datetime.fromisoformat(normalized).date()
            date_context.update(month=resolved.month, year=resolved.year)
            payload = {**payload, "date": normalized}
            if "slot" in payload and "T" in str(payload["slot"]):
                payload["slot"] = f"{normalized}{str(payload['slot'])[10:]}"
            log.info("date_resolution status=resolved iso=%s", normalized)
        payload = _complete_slot(payload, operation)
        fields = {key: payload[key] for key in FORWARDED_FIELDS if key in payload}
        if operation in CONFIRMED_OPERATIONS and fields.get("confirmed") is not True:
            await params.result_callback({
                "ok": False, "operation": operation, "error": "confirmation_required",
                "message": (
                    "If the caller has already said yes out loud to this exact change, "
                    f"call {operation} again right now with confirmed=true in the payload "
                    "(same other fields) — do not ask the caller to confirm again. Only ask "
                    "the caller for a fresh yes if they have not actually confirmed yet."
                ),
            })
            return
        if operation in ("book", "reschedule") and not fields.get("new_slot" if operation == "reschedule" else "slot"):
            await params.result_callback({
                "ok": False, "operation": operation, "error": "slot_required",
                "message": ("No exact time was sent. Call availability for the day, pick one of the returned "
                            "times the caller chose, and send it in the slot field (new_slot for reschedule) "
                            "exactly as returned, for example 2026-12-19T16:00:00+05:30."),
            })
            return
        call_uuid = caller.get('call_uuid', '')
        if call_uuid and operation == 'summary':
            fields['call_id'] = call_uuid
        if call_uuid and operation == 'callback':
            fields['event_id'] = f'{call_uuid}-callback'
        if operation in ("book", "reschedule"):
            selected = fields["new_slot" if operation == "reschedule" else "slot"]
            if not isinstance(selected, str) or selected not in offered_slots:
                await params.result_callback({"ok": False, "operation": operation,
                                              "error": "slot_not_offered",
                                              "message": "Check availability and confirm an exact returned slot first."})
                return
            if operation == "book":
                name = fields.get("patient_alias")
                if not isinstance(name, str) or not name.strip() or _date_words(name) in {
                    "", "caller", "patient", "guest", "unknown", "not provided", "n a", "none"
                }:
                    await params.result_callback({"ok": False, "operation": operation,
                                                  "error": "patient_name_required",
                                                  "message": "Ask for the patient's name before booking."})
                    return
                fields["patient_alias"] = name.strip()
                # On unless the caller refused; the backend only accepts a real boolean.
                refused = str(fields.get("whatsapp_consent", True)).strip().lower() in {"false", "no", "0"}
                fields["whatsapp_consent"] = not refused
            # Do not send a second, model-supplied date that can conflict with the verified slot.
            fields["date"] = selected[:10]
        if operation in OWN_NUMBER_ONLY:
            supplied = fields.get('phone')
            if not caller_phone or (supplied and not _same_number(supplied, caller_phone)):
                await params.result_callback({
                    'ok': False, 'operation': operation, 'error': 'own_number_only',
                    'message': ("For privacy I can only look up or change bookings made from the number "
                                "you are calling from. I can arrange a callback from the clinic instead."),
                })
                return
            fields['phone'] = caller_phone
        elif operation in ('book', 'callback') and caller_phone:
            # A booking belongs to the number being called from, and likewise a callback
            # is placed to the person currently on the phone - never to a third-party
            # number the model was told to pass through. Model-supplied phone is only a
            # fallback for an anonymous/withheld caller who has no caller_phone at all
            # and must give a number verbally for the clinic to call back.
            fields['phone'] = caller_phone
        elif operation in {'book', 'callback'}:
            fields['phone'] = _e164(fields.get('phone', '')) or caller_phone
        request_body = {'client_id': client_id, 'operation': operation, **fields}
        try:
            tool_started = datetime.now(ZoneInfo("Asia/Kolkata"))
            log.info("tool_call_start operation=%s", operation)
            async with httpx.AsyncClient(timeout=10) as client:
                response = await client.post(
                    url,
                    json=request_body,
                    headers={
                        os.getenv("N8N_DENTAL_AUTH_HEADER", "Authorization"): (
                            token
                        ),
                        "Content-Type": "application/json",
                    },
                )
                response.raise_for_status()
                result = response.json()
            if not isinstance(result, dict):
                raise ValueError("Backend response must be a JSON object")
            if not isinstance(result.get('ok'), bool):
                raise ValueError("Backend response field 'ok' must be boolean")
            if "operation" in result and result["operation"] != operation:
                raise ValueError("Backend response operation mismatch")
            tool_ms = (datetime.now(ZoneInfo("Asia/Kolkata")) - tool_started).total_seconds() * 1000
            log.info("tool_call_end operation=%s ok=%s duration_ms=%.1f", operation, result['ok'], tool_ms)
            if operation == "availability" and result["ok"]:
                slots = result.get("available_slots")
                if isinstance(slots, list):
                    offered_slots.update(s for s in slots if isinstance(s, str)
                                         and re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+05:30", s)
                                         and s.startswith(normalized + "T"))
                result = {**result, "resolved_date_label": resolved.strftime("%A, %d %B %Y")}
                say_as = spoken_day(resolved, now_ist())
                if say_as:
                    result["say_date_as"] = say_as
            if operation in ("book", "reschedule") and result["ok"]:
                offered_slots.clear()
            dictated = _e164(str(payload.get("phone") or ""))
            if (operation in ("book", "callback") and result["ok"] and caller_phone and dictated
                    and not _same_number(dictated, caller_phone)):
                # The other number is not used; the caller must hear that, not just "okay".
                result = {**result, "phone_note": (
                    "The different number was not used. Tell the caller plainly that this goes to "
                    "the number they are calling from.")}
            if result.get("error") in {"valid_iso_date_required", "invalid date", "unavailable date"}:
                await params.result_callback({"ok": False, "operation": operation,
                                              "error": "date_clarification_required",
                                              "message": "Please tell me the exact future date."})
                return
            if result['ok'] and operation in CONFIRMED_OPERATIONS:
                call_state["done"] = True
            await params.result_callback(
                {"ok": result['ok'], "operation": operation, "data": result}
            )
        except (httpx.HTTPError, ValueError, json.JSONDecodeError) as exc:
            await params.result_callback(
                {"ok": False, "operation": operation, "error": str(exc)}
            )

    async def hang_up(goodbye: str) -> None:
        """Speak the goodbye, then end the pipeline; Pipecat's Plivo serializer then cuts the call."""
        if call_state.get("ending"):
            return
        call_state["ending"] = True
        from pipecat.frames.frames import EndFrame, TTSSpeakFrame
        log.info("hang_up_by_agent")
        await worker.queue_frames([TTSSpeakFrame(goodbye), EndFrame()])

    async def end_call_tool(params) -> None:
        from pipecat.frames.frames import FunctionCallResultProperties
        goodbye = str(params.arguments.get("goodbye") or "").strip()[:200]
        await params.result_callback({"ok": True}, properties=FunctionCallResultProperties(run_llm=False))
        await hang_up(goodbye or goodbye_line(context.get_messages(truncate_large_values=True)))

    end_tool = FunctionSchema(
        name="end_call",
        description=("Say goodbye and hang up. Use only when the caller's request is finished and they "
                     "said no to more help, said bye, or asked you to cut the call."),
        properties={"goodbye": {"type": "string",
                                "description": "One short goodbye sentence in the caller's language."}},
        required=["goodbye"],
        handler=end_call_tool,
    )
    dental_tool = FunctionSchema(
        name="dental_backend",
        description=(
            "Use the authenticated dental backend. Choose exactly one operation: "
            "knowledge, availability, book, find, reschedule, cancel, callback, or summary. "
            "Never claim an appointment was changed unless this tool returns ok=true."
        ),
        properties={
            "operation": {
                "type": "string",
                "enum": [
                    "knowledge",
                    "availability",
                    "book",
                    "find",
                    "reschedule",
                    "cancel",
                    "callback",
                    "summary",
                ],
                "description": "The single backend operation to execute.",
            },
            "payload": {
                "type": "object",
                "description": (
                    "Fields are sent flat to the backend. For availability copy the exact spoken date "
                    "phrase into date, e.g. 'परसों' or 'day after tomorrow'; never calculate it. "
                    "When reading back, name the day with say_date_as if present, else resolved_date_label. For book, send slot as the "
                    "full ISO time copied exactly from availability, e.g. 2026-12-19T16:00:00+05:30; "
                    "for reschedule use new_slot the same way. Other fields: phone, booking_id, "
                    "patient_alias, reason, confirmed=true only "
                    "after explicit confirmation, whatsapp_consent=false only if the caller "
                    "said they do not want WhatsApp messages, and summary text for the summary operation. "
                    "Booking ids, call ids and event ids are handled by the system."
                ),
                "additionalProperties": True,
            },
        },
        required=["operation", "payload"],
        handler=dental_backend_tool,
    )
    context = LLMContext(tools=[dental_tool, end_tool])
    silence_seconds = float(os.getenv("CALLER_SILENCE_SECONDS", "10") or 10)
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(vad_analyzer=SileroVADAnalyzer(),
                                            user_idle_timeout=silence_seconds),
    )

    @user_aggregator.event_handler("on_user_turn_started")
    async def on_caller_speaks(_aggregator, *_args):
        call_state["silent"] = 0

    @user_aggregator.event_handler("on_user_turn_idle")
    async def on_caller_silent(_aggregator, *_args):
        if call_state.get("ending"):
            return
        messages = context.get_messages(truncate_large_values=True)
        if silence_action(call_state) == "end":
            await hang_up(goodbye_line(messages))
            return
        from pipecat.frames.frames import TTSSpeakFrame
        line = ("Are you still there? Can I help with anything else?" if caller_speaks_english(messages)
                else "Hello, आप line पर हैं? और कुछ help चाहिए?")
        await worker.queue_frames([TTSSpeakFrame(line)])
    pipeline = Pipeline(
        [
            transport.input(),
            stt,
            user_aggregator,
            llm,
            tts,
            transport.output(),
            assistant_aggregator,
        ]
    )
    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=8000,
            audio_out_sample_rate=8000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )
    runner = WorkerRunner(handle_sigint=handle_sigint)
    await runner.add_workers(worker)

    async def notify_n8n(event: str, caller: dict[str, str]) -> None:
        # Best-effort call-lifecycle ping: must never raise, never delay the greeting
        # or call teardown, and never block on a slow/unreachable n8n (same discipline
        # as send_transcript below). The backend's ordinary-operation branch requires
        # top-level client_id/operation, which this previously never sent - it was
        # silently rejected as clinic_unavailable rather than recorded. Sent through the
        # same 'transcript' event branch (the only branch that doesn't require an
        # operation) with a distinct call_id suffix so it never collides with the real
        # transcript row for this call.
        if os.getenv('N8N_LIFECYCLE_ENABLED', 'false').lower() != 'true':
            return
        url = os.getenv("N8N_DENTAL_WEBHOOK_URL", "").strip()
        token = os.getenv("N8N_DENTAL_WEBHOOK_TOKEN", "").strip()
        if not url or not token:
            return
        try:
            payload = {
                "event": "transcript",
                "call_id": f"{caller.get('call_uuid', '')}-{event}",
                "client_id": client_id,
                "caller_phone": caller_phone,
                "started_at": now_ist().isoformat(),
                "ended_at": now_ist().isoformat(),
                "duration_seconds": 0,
                "turn_count": 0,
                "transcript_text": f"[lifecycle event: {event}]",
            }
            async with httpx.AsyncClient(timeout=5) as client:
                response = await client.post(
                    url,
                    json=payload,
                    headers={os.getenv("N8N_DENTAL_AUTH_HEADER", "Authorization"): token},
                )
                response.raise_for_status()
        except Exception:
            log.exception("lifecycle_notify_failed; call itself is unaffected")

    call_started_at = now_ist()

    async def send_transcript() -> None:
        # Best-effort call logging: must never raise, never delay call teardown, and
        # never block on a slow/unreachable n8n. Failures are logged and swallowed.
        if os.getenv('TRANSCRIPT_LOGGING_ENABLED', 'true').lower() != 'true':
            return
        if call_state.get("transcript_sent"):
            return
        call_state["transcript_sent"] = True
        url = os.getenv("N8N_DENTAL_WEBHOOK_URL", "").strip()
        token = os.getenv("N8N_DENTAL_WEBHOOK_TOKEN", "").strip()
        if not url or not token:
            return
        try:
            transcript_text, turns = format_transcript(context.get_messages(truncate_large_values=True))
            ended_at = now_ist()
            payload = {
                "event": "transcript",
                "call_id": caller.get("call_uuid", ""),
                "client_id": client_id,
                "caller_phone": caller_phone,
                "started_at": call_started_at.isoformat(),
                "ended_at": ended_at.isoformat(),
                "duration_seconds": max(0, int((ended_at - call_started_at).total_seconds())),
                "turn_count": turns,
                "transcript_text": transcript_text,
            }
            async with httpx.AsyncClient(timeout=8) as client:
                response = await client.post(
                    url, json=payload,
                    headers={os.getenv("N8N_DENTAL_AUTH_HEADER", "Authorization"): token},
                )
                response.raise_for_status()
        except Exception:
            log.exception("transcript_send_failed; call itself is unaffected")

    already_greeted = False

    @transport.event_handler("on_client_connected")
    async def on_connected(_transport, _client):
        # Some transports fire on_client_connected more than once for a single call
        # (seen in production: the 'knowledge' lookup was fetched twice at the start
        # of real calls, seconds apart, with nothing in between to explain a second
        # genuine connect). Without this guard, every extra firing re-adds a 'greet
        # the caller' instruction and re-runs the LLM mid-conversation, producing a
        # stray, context-less reply alongside whatever the caller actually just said -
        # which is exactly the 'agent says something twice in a row' pattern reported
        # from a real call. Only the first connection should ever trigger the greeting.
        nonlocal already_greeted
        if already_greeted:
            log.warning("on_client_connected_fired_again; ignoring duplicate greeting trigger")
            return
        already_greeted = True
        await notify_n8n("call_started", caller or {})
        context.add_message({"role": "developer", "content": "Greet the caller briefly, in English."})
        await worker.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def on_disconnected(_transport, _client):
        # Worker cancellation closes STT/TTS sockets and stops local state when
        # Plivo sends the stream stop/hangup event.
        await notify_n8n("call_ended", caller or {})
        await send_transcript()
        await runner.cancel()

    await runner.run()
    if call_state.get("ending"):  # we hung up, so no disconnect event is guaranteed
        await notify_n8n("call_ended", caller or {})
        await send_transcript()



def _transport_params():
    mixer = make_ambience_mixer()
    if mixer is not None:
        try:
            return FastAPIWebsocketParams(audio_in_enabled=True, audio_out_enabled=True,
                                          audio_out_mixer=mixer)
        except Exception:
            log.exception("ambience_params_rejected; continuing without background sound")
    return FastAPIWebsocketParams(audio_in_enabled=True, audio_out_enabled=True)


async def bot(runner_args: RunnerArguments) -> None:
    transport = await create_transport(
        runner_args,
        {"plivo": lambda: _transport_params()},
    )
    caller = getattr(runner_args.websocket, "scope", {}).get("afterhours_caller", {})
    await run_bot(transport, runner_args.handle_sigint, caller)
