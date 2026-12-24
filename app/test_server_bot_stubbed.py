"""Run: python test_server_bot_stubbed.py

Tests the server's caller policy/answer flow and the bot's backend tool with
stand-ins for fastapi, pipecat and httpx, so it needs no installs and makes no network calls.
"""
import asyncio
import importlib
import json
import os
import sys
import types
from unittest.mock import AsyncMock, MagicMock

# ---------------------------------------------------------------- stand-ins
def module(name, **attrs):
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    sys.modules[name] = mod
    return mod


class HTTPException(Exception):
    def __init__(self, status_code, detail=""):
        self.status_code, self.detail = status_code, detail


class Response:
    def __init__(self, content="", media_type=""):
        self.content, self.media_type = content, media_type


class FastAPI:
    def __init__(self, **kw): pass
    def get(self, *a, **k): return lambda fn: fn
    def api_route(self, *a, **k): return lambda fn: fn
    def websocket(self, *a, **k): return lambda fn: fn


module("uvicorn")
module("dotenv", load_dotenv=lambda *a, **k: None)
module("fastapi", FastAPI=FastAPI, HTTPException=HTTPException, Request=object,
       WebSocket=object, WebSocketDisconnect=Exception)
module("starlette"); module("starlette.responses", Response=Response)

# ---------------------------------------------------------------- server tests
os.environ.update({"VOICE_CALLS_ENABLED": "true", "PLIVO_VALIDATE_SIGNATURE": "false",
                   "PUBLIC_BASE_URL": "https://example.test"})
for key in ("ALLOWED_TEST_CALLER", "ALLOWED_CALLERS", "NUMBER_CLIENT_MAP", "DEFAULT_CLIENT_ID",
            "MAX_CONCURRENT_CALLS", "MAX_CALLS_PER_CALLER_HOUR", "MAX_CALLS_PER_DAY"):
    os.environ.pop(key, None)
server = importlib.import_module("plivo_inbound_server")

# privacy: no speech or caller numbers in the log
import logging
assert logging.getLogger("uvicorn.error").level == logging.WARNING
_record = {"message": "llm: Failed to parse function call arguments: {'name': 'Asha'}"}
server._redact_speech(_record)
assert _record["message"] == "llm: Failed to parse function call arguments: [redacted]"


class FakeRequest:
    def __init__(self, frm, to="918031278797", uuid="u1"):
        self.method = "POST"
        self._body = f"From={frm}&To={to}&CallUUID={uuid}&Direction=inbound".encode()
        self.query_params, self.headers = {}, {"host": "example.test"}
        self.url = "https://example.test/"
    async def body(self): return self._body


def answer(frm, **kw):
    server.limiter = server.CallLimiter()
    return asyncio.run(server.answer(FakeRequest(frm, **kw)))


# 1. any caller is accepted when no allowlist is set, and routed to client 'saroj-dental'
res = answer("919876543210")
assert "<Stream" in res.content and "client_id=saroj-dental" in res.content, res.content
assert "from=919876543210" in res.content

# 2. an allowlist still restricts callers, with a spoken message rather than a bare 403
os.environ["ALLOWED_TEST_CALLER"] = "+919830333246"
assert "<Stream" in answer("+919830333246").content
res = answer("919876543210")
assert "<Speak>" in res.content and "<Hangup/>" in res.content and "<Stream" not in res.content
os.environ.pop("ALLOWED_TEST_CALLER")

# 3. routing by dialed number; unknown numbers are rejected politely
os.environ["NUMBER_CLIENT_MAP"] = json.dumps({"+918031278797": "saroj-dental"})
assert "client_id=saroj-dental" in answer("919876543210", to="918031278797").content
res = answer("919876543210", to="919999999999")
assert "not in service" in res.content and "<Stream" not in res.content
os.environ.pop("NUMBER_CLIENT_MAP")

# 4. limits: the 3rd simultaneous call is told the lines are busy
os.environ["MAX_CONCURRENT_CALLS"] = "2"
server.limiter = server.CallLimiter()
for n in (1, 2):
    r = asyncio.run(server.answer(FakeRequest(f"9198000000{n:02d}", uuid=f"c{n}")))
    assert "<Stream" in r.content
r = asyncio.run(server.answer(FakeRequest("919800000003", uuid="c3")))
assert "busy" in r.content and "<Stream" not in r.content
os.environ.pop("MAX_CONCURRENT_CALLS")

# 5. Plivo posts the hang-up to the same address: it frees the slot and is not counted as a call
class PlivoEvent(FakeRequest):
    def __init__(self, frm, event, uuid="h1"):
        super().__init__(frm, uuid=uuid)
        self._body += f"&Event={event}".encode()

server.limiter = server.CallLimiter()
assert "<Stream" in asyncio.run(server.answer(PlivoEvent("919800000009", "StartApp"))).content
assert server.limiter.active_count() == 1
for _ in range(2):  # while the slot is held, and again after it has been released
    r = asyncio.run(server.answer(PlivoEvent("919800000009", "Hangup")))
    assert r.media_type == "application/xml" and "<Stream" not in r.content and "<Speak>" not in r.content
    assert server.limiter.active_count() == 0 and server.limiter._day_count == 1
    assert len(server.limiter._recent["919800000009"]) == 1

# 6. kill switch and signature gate still work
os.environ["VOICE_CALLS_ENABLED"] = "false"
try:
    asyncio.run(server.answer(FakeRequest("919876543210"))); raise AssertionError("should be 503")
except HTTPException as exc:
    assert exc.status_code == 503
os.environ["VOICE_CALLS_ENABLED"] = "true"
os.environ["PLIVO_VALIDATE_SIGNATURE"] = "true"
for request in (FakeRequest("919876543210"), PlivoEvent("919876543210", "Hangup")):
    try:
        asyncio.run(server.answer(request)); raise AssertionError("should be 403")
    except HTTPException as exc:
        assert exc.status_code == 403
os.environ["PLIVO_VALIDATE_SIGNATURE"] = "false"
print("server tests passed")

# ---------------------------------------------------------------- bot tests
class FunctionSchema:
    def __init__(self, **kw): self.__dict__.update(kw)

class Anything:
    def __init__(self, *a, **k): pass
    Settings = staticmethod(lambda **k: k)

captured = {}
caller_messages = []
class TestContext(Anything):
    def get_messages(self, **kwargs): return caller_messages

class FakeRunner:
    def __init__(self, **k):
        self.add_workers, self.run, self.cancel = AsyncMock(), AsyncMock(), AsyncMock()

class FakeTransport(MagicMock):
    def event_handler(self, name): return lambda fn: fn

class FakeClient:
    def __init__(self, **k): pass
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False
    async def post(self, url, json=None, headers=None):
        captured["body"], captured["headers"] = json, headers
        resp = MagicMock(); resp.raise_for_status = lambda: None
        def result():
            body = {"ok": True, "operation": json["operation"]}
            if json["operation"] == "availability":
                body["available_slots"] = [json["date"] + t for t in
                                           ("T11:00:00+05:30", "T16:00:00+05:30")]
            return body
        resp.json = result
        return resp

module("httpx", AsyncClient=FakeClient, HTTPError=Exception)
for name, attrs in {
    "pipecat": {}, "pipecat.audio": {}, "pipecat.audio.vad": {},
    "pipecat.audio.vad.silero": {"SileroVADAnalyzer": Anything},
    "pipecat.frames": {}, "pipecat.frames.frames": {"LLMRunFrame": Anything},
    "pipecat.adapters": {}, "pipecat.adapters.llm": {}, "pipecat.adapters.llm.schemas": {},
    "pipecat.adapters.llm.schemas.function_schema": {"FunctionSchema": FunctionSchema},
    "pipecat.pipeline": {}, "pipecat.pipeline.pipeline": {"Pipeline": Anything},
    "pipecat.pipeline.worker": {"PipelineParams": Anything, "PipelineWorker": Anything},
    "pipecat.processors": {}, "pipecat.processors.aggregators": {},
    "pipecat.processors.aggregators.llm_context": {"LLMContext": TestContext},
    "pipecat.processors.aggregators.llm_response_universal": {
        "LLMContextAggregatorPair": lambda *a, **k: (MagicMock(), MagicMock()),
        "LLMUserAggregatorParams": Anything},
    "pipecat.runner": {}, "pipecat.runner.types": {"RunnerArguments": object},
    "pipecat.runner.utils": {"create_transport": AsyncMock()},
    "pipecat.services": {}, "pipecat.services.plivo": {}, "pipecat.services.plivo.tts": {"PlivoTTSService": Anything},
    "pipecat.services.sarvam": {}, "pipecat.services.sarvam.llm": {"SarvamLLMService": Anything},
    "pipecat.services.sarvam.stt": {"SarvamRealtimeSTTService": Anything},
    "pipecat.transports": {}, "pipecat.transports.base_transport": {"BaseTransport": object},
    "pipecat.transports.websocket": {}, "pipecat.transports.websocket.fastapi": {"FastAPIWebsocketParams": Anything},
    "pipecat.workers": {}, "pipecat.workers.runner": {"WorkerRunner": FakeRunner},
}.items():
    module(name, **attrs)

os.environ.update({"SARVAM_API_KEY": "x", "PLIVO_AUTH_ID": "x", "PLIVO_AUTH_TOKEN": "x",
                   "N8N_DENTAL_WEBHOOK_URL": "https://n8n.example/hook", "N8N_DENTAL_WEBHOOK_TOKEN": "t",
                   "N8N_WRITES_ENABLED": "true"})
bot = importlib.import_module("plivo_inbound_bot")
CALLER = {"client_id": "saroj-dental", "from": "+919876543210", "to": "+918031278797", "call_uuid": "u1"}
# capture the backend tool handler with a recording FunctionSchema
recorded = {}
class Recording(FunctionSchema):
    def __init__(self, **kw):
        super().__init__(**kw); recorded["tool"] = self
bot.FunctionSchema = Recording
asyncio.run(bot.run_bot(FakeTransport(), False, CALLER))
handler = recorded["tool"].handler
from datetime import date as _test_date
_real_normalize = bot.normalize_date
bot.normalize_date = lambda value, **kw: _real_normalize(value, today=_test_date(2026, 12, 19), **kw)


def call(operation, payload):
    captured.clear()
    params = MagicMock(); params.arguments = {"operation": operation, "payload": payload}
    params.result_callback = AsyncMock()
    asyncio.run(handler(params))
    return params.result_callback.call_args.args[0]


# The failed real scenario: the model substituted Tuesday for spoken परसों.
caller_messages[:] = [{"role": "assistant", "content": "2026-12-22"},
                      {"role": "user", "content": "परसों शाम का समय है?"}]
out = call("availability", {"date": "2026-12-22"})
assert out["error"] == "date_not_grounded" and "body" not in captured
out = call("availability", {"date": "परसों"})
assert out["ok"] and captured["body"]["date"] == "2026-12-21"
assert out["data"]["resolved_date_label"] == "Monday, 21 December 2026"
_real_now = bot.now_ist
bot.now_ist = lambda: _real_now().replace(year=2026, month=12, day=19, hour=14)
assert call("availability", {"date": "परसों"})["data"]["say_date_as"] == "day after tomorrow / परसों"
bot.now_ist = _real_now
out = call("book", {"slot": "2026-12-22T11:00:00+05:30", "patient_alias": "Asha", "confirmed": True})
assert out["error"] == "slot_not_offered" and "body" not in captured
out = call("book", {"slot": "2026-12-21T14:00:00+05:30", "patient_alias": "Asha", "confirmed": True})
assert out["error"] == "slot_not_offered" and "body" not in captured
caller_messages[:] = [{"role": "user", "content": "day after tomorrow, please"}]
assert call("availability", {"date": "tomorrow"})["error"] == "date_not_grounded"
caller_messages[:] = [{"role": "user", "content": "19 dec, please"}]
out = call("availability", {"date": "19 dec"})
assert out["ok"] and captured["body"] == {"client_id": "saroj-dental", "operation": "availability", "date": "2026-12-19"}, captured
caller_messages[:] = [{"role": "user", "content": "blah"}]
out = call("availability", {"date": "blah"})
assert out["error"] == "date_clarification_required"
assert call("book", {"slot": "2026-12-19T11:00:00+05:30", "patient_alias": "Asha", "confirmed": True})["error"] == "slot_not_offered"
caller_messages[:] = [{"role": "user", "content": "19 dec"}]
assert call("availability", {"date": "19 dec"})["ok"]
assert call("book", {"slot": "2026-12-19T11:00:00+05:30", "patient_alias": "Caller", "confirmed": True})["error"] == "patient_name_required"
assert "body" not in captured

# booking: needs confirmation; consent + phone default from caller ID are forwarded
out = call("book", {"slot": "2026-12-19T11:00:00+05:30", "patient_alias": "Asha"})
assert out["error"] == "confirmation_required" and out["operation"] == "book" and "confirmed=true" in out["message"]
out = call("book", {"slot": "2026-12-19T11:00:00+05:30", "patient_alias": "Asha", "confirmed": True,
                    "whatsapp_consent": True, "reported_concern": "toothache"})
b = captured["body"]
assert out["ok"] and b["phone"] == "+919876543210" and b["whatsapp_consent"] is True
assert b["reported_concern"] == "toothache" and b["client_id"] == "saroj-dental"

# WhatsApp is on for every booking without asking; only a refusal turns it off
for sent, kept in ((None, True), (False, False), ("false", False)):
    caller_messages[:] = [{"role": "user", "content": "19 dec"}]
    assert call("availability", {"date": "19 dec"})["ok"]
    wanted = {"slot": "2026-12-19T11:00:00+05:30", "patient_alias": "Asha", "confirmed": True}
    if sent is not None:
        wanted["whatsapp_consent"] = sent
    assert call("book", wanted)["ok"] and captured["body"]["whatsapp_consent"] is kept

# reschedule/cancel also require confirmed=true, with a message telling the model to resend
# confirmed=true rather than re-asking the caller (the actual bug a real call hit: the model
# re-asked the caller for "yes" forever because the first error gave it nothing to act on).
caller_messages[:] = [{"role": "user", "content": "22 dec"}]
assert call("availability", {"date": "22 dec"})["ok"]  # populate offered_slots for 22 Dec
out = call("reschedule", {"booking_id": "B1", "new_slot": "2026-12-22T16:00:00+05:30"})
assert out["error"] == "confirmation_required" and "confirmed=true" in out["message"]
out = call("reschedule", {"booking_id": "B1", "new_slot": "2026-12-22T16:00:00+05:30", "confirmed": True})
assert out["ok"] and captured["body"]["confirmed"] is True
caller_messages[:] = [{"role": "user", "content": "19 dec"}]  # restore for the tests below

# privacy: lookups/cancels only for the caller's own number
out = call("find", {"phone": "+919111111111"})
assert out["error"] == "own_number_only" and "body" not in captured
out = call("cancel", {"booking_id": "B1", "confirmed": True, "phone": "09876543210"})   # same last 10 digits
assert out["ok"] and captured["body"]["phone"] == "+919876543210"
out = call("find", {})
assert out["ok"] and captured["body"]["phone"] == "+919876543210"

# writes stay behind N8N_WRITES_ENABLED; reads do not
os.environ["N8N_WRITES_ENABLED"] = "false"
assert call("book", {"confirmed": True})["error"].startswith("Backend writes disabled")
assert call("find", {})["error"].startswith("Backend writes disabled")
assert call("knowledge", {})["ok"] is True
assert call("nonsense", {})["error"].startswith("Invalid operation")
os.environ["N8N_WRITES_ENABLED"] = "true"

# a withheld caller ID cannot manage bookings
CALLER2 = dict(CALLER, **{"from": ""})
asyncio.run(bot.run_bot(FakeTransport(), False, CALLER2))
handler = recorded["tool"].handler
assert call("cancel", {"booking_id": "B1", "confirmed": True})["error"] == "own_number_only"
print("bot tests passed")

# call_id / event_id come from the call itself, not from the model
os.environ["N8N_WRITES_ENABLED"] = "true"
asyncio.run(bot.run_bot(FakeTransport(), False, CALLER))
handler = recorded["tool"].handler
call("summary", {"summary": "Booked a checkup", "call_id": "model-made-this"})
assert captured["body"]["call_id"] == CALLER["call_uuid"], captured["body"]
call("callback", {"confirmed": True, "event_id": "model-made-this"})
assert captured["body"]["event_id"] == CALLER["call_uuid"] + "-callback", captured["body"]

# clinic lookup by dialed number through n8n, cached, with fallback when n8n is down
lookups = []
class ResolverClient(FakeClient):
    fail = False
    async def post(self, url, json=None, headers=None):
        lookups.append(json["To"])
        if ResolverClient.fail: raise RuntimeError("n8n down")
        resp = MagicMock(); resp.raise_for_status = lambda: None
        known = {"+918031278797": {"ok": True, "client_id": "saroj-dental"}}
        resp.json = lambda: known.get(json["To"], {"ok": False, "error": "unknown_called_number"})
        return resp
sys.modules["httpx"].AsyncClient = ResolverClient
os.environ.update({"N8N_RESOLVE_URL": "https://n8n.test/webhook/dental-resolve-clinic",
                   "N8N_DENTAL_WEBHOOK_TOKEN": "t"})
assert asyncio.run(server._resolve_client("+918031278797")) == "saroj-dental"
assert asyncio.run(server._resolve_client("+918031278797")) == "saroj-dental"
assert lookups == ["+918031278797"], lookups          # second call served from cache
assert asyncio.run(server._resolve_client("+910000000000")) is None
ResolverClient.fail = True
server._CLINIC_CACHE.clear()
assert asyncio.run(server._resolve_client("+918031278797")) is None   # down and nothing cached
print("routing tests passed")

# phone numbers from Plivo arrive without '+': the backend must still get E.164, tied to the caller
sys.modules["httpx"].AsyncClient = FakeClient
os.environ["N8N_WRITES_ENABLED"] = "true"
CALLER3 = dict(CALLER, **{"from": "919876543210"})
asyncio.run(bot.run_bot(FakeTransport(), False, CALLER3))
handler = recorded["tool"].handler
assert call("availability", {"date": "19 dec"})["ok"]
assert call("book", {"confirmed": True, "slot": "2026-12-19T16:00:00+05:30",
                     "patient_alias": "Asha", "phone": "+911111111111"})["ok"]
assert captured["body"]["phone"] == "+919876543210", captured["body"]
for given, flagged in (("+911111111111", True), ("9876543210", False), ("", False), ("3699", False)):
    assert call("availability", {"date": "19 dec"})["ok"]
    out = call("book", {"confirmed": True, "slot": "2026-12-19T16:00:00+05:30",
                        "patient_alias": "Asha", "phone": given})
    assert out["ok"] and ("phone_note" in out["data"]) is flagged, (given, out)
    assert captured["body"]["phone"] == "+919876543210", captured["body"]
call("find", {})
assert captured["body"]["phone"] == "+919876543210", captured["body"]
assert bot._e164("09876543210") == "+919876543210" and bot._e164("12") == ""
print("phone tests passed")


def _slot_tests():
    import importlib
    bot = importlib.import_module("plivo_inbound_bot")
    f = bot._complete_slot
    assert f({"date": "2026-12-19", "time": "16:00"}, "book")["slot"] == "2026-12-19T16:00:00+05:30"
    assert f({"date": "2026-12-19", "slot_time": "4:30 pm"}, "book")["slot"] == "2026-12-19T16:30:00+05:30"
    assert f({"date": "2026-12-19", "slot": "16:00"}, "book")["slot"] == "2026-12-19T16:00:00+05:30"
    assert f({"date": "2026-12-19", "new_slot": "5 pm"}, "reschedule")["new_slot"] == "2026-12-19T17:00:00+05:30"
    good = {"slot": "2026-12-19T16:00:00+05:30", "date": "2026-12-19"}
    assert f(good, "book") == good
    assert "slot" not in f({"date": "2026-12-19"}, "book")
    assert f({"date": "2026-12-19", "time": "9 am"}, "find") == {"date": "2026-12-19", "time": "9 am"}
    print("slot tests passed")


def _prompt_tests():
    import asyncio, importlib
    bot = importlib.import_module("plivo_inbound_bot")
    custom = bot.build_instruction("You are Rhea, calm and formal.")
    assert custom.startswith("You are Rhea, calm and formal.") and "BOOKING FLOW" in custom and "Calendar:" in custom
    default = bot.build_instruction("")
    assert "Meera" in default and "BOOKING FLOW" in default
    assert "SAYING THE DATE" in default and "full date" not in default
    assert "never ask the caller whether to send a WhatsApp" in default
    assert "ask if they want a WhatsApp" not in default
    assert "Never ask for a phone or callback number" in default and "number is hidden" not in default
    assert "to the number they are calling from" in default
    hidden = bot.build_instruction("", has_caller_id=False)
    assert "number is hidden" in hidden and "Never ask for a phone" not in hidden

    class Resp:
        def __init__(self, d): self.d = d
        def json(self): return self.d

    def fake(d, boom=False):
        class C:
            def __init__(self, **k): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *a): return False
            async def post(self, *a, **k):
                if boom: raise RuntimeError("down")
                return Resp(d)
        return C

    os.environ["N8N_DENTAL_WEBHOOK_URL"] = "https://x/y"; os.environ["N8N_DENTAL_WEBHOOK_TOKEN"] = "t\r"
    orig = bot.httpx.AsyncClient
    try:
        bot.httpx.AsyncClient = fake({"ok": True, "agent_prompt": " Be brief. "})
        assert asyncio.run(bot.fetch_agent_prompt("saroj-dental")) == "Be brief."
        bot.httpx.AsyncClient = fake({"ok": True, "agent_prompt": ""})
        assert asyncio.run(bot.fetch_agent_prompt("saroj-dental")) == ""
        bot.httpx.AsyncClient = fake({"ok": False, "error": "clinic_unavailable"})
        assert asyncio.run(bot.fetch_agent_prompt("nope")) == ""
        bot.httpx.AsyncClient = fake({}, boom=True)
        assert asyncio.run(bot.fetch_agent_prompt("saroj-dental")) == ""
    finally:
        bot.httpx.AsyncClient = orig
    print("prompt tests passed")


def _ambience_tests():
    import numpy as np
    tone = bot.RoomTone(volume=0.05)
    tone.start(8000)
    silent = bytes(320)  # 20 ms of silence at 8 kHz
    out = tone.mix_bytes(silent)
    assert len(out) == len(silent) and out != silent
    a = np.frombuffer(out, dtype=np.int16)
    assert 0 < np.abs(a).max() < 3000, np.abs(a).max()   # soft, not loud
    speech = (np.sin(np.arange(160) / 3) * 12000).astype(np.int16).tobytes()
    mixed = np.frombuffer(tone.mix_bytes(speech), dtype=np.int16)
    assert np.abs(mixed.astype(int) - np.frombuffer(speech, dtype=np.int16)).max() < 3000
    for _ in range(2000):  # long call: loops without error or growth
        tone.mix_bytes(silent)
    assert not tone.failed
    bad = bot.RoomTone(); bad.start(8000); bad.loop = None
    assert bad.mix_bytes(speech) == speech          # unstarted -> audio unchanged
    odd = bot.RoomTone(); odd.start(8000)
    assert odd.mix_bytes(b"\x01") == b"\x01" or odd.failed   # bad input never raises
    assert bot.make_ambience_mixer is not None
    os.environ["AMBIENCE_ENABLED"] = "false"
    assert bot.make_ambience_mixer() is None
    del os.environ["AMBIENCE_ENABLED"]

    # RecordingTone: loops a real WAV file instead of the synthetic generator, including
    # resampling when the file's rate differs from the call's 8 kHz telephony rate.
    import wave
    import tempfile
    with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as f:
        wav_path = f.name
    try:
        src_rate = 16000
        t = np.arange(src_rate * 2) / src_rate  # 2 seconds
        clip = (np.sin(2 * np.pi * 300 * t) * 20000).astype(np.int16)
        with wave.open(wav_path, "wb") as wf:
            wf.setnchannels(1); wf.setsampwidth(2); wf.setframerate(src_rate)
            wf.writeframes(clip.tobytes())
        rt = bot.RecordingTone(wav_path, volume=0.05)
        rt.start(8000)  # resample 16 kHz file down to the call's 8 kHz
        assert rt.loop is not None and len(rt.loop) > 0
        out = rt.mix_bytes(silent)
        assert len(out) == len(silent) and out != silent
        a = np.frombuffer(out, dtype=np.int16)
        assert 0 < np.abs(a).max() < 3000, np.abs(a).max()
        for _ in range(500):  # loops across the file boundary without error
            rt.mix_bytes(silent)
        assert not rt.failed
        missing = bot.RecordingTone("/nonexistent/path.wav", volume=0.05)
        try:
            missing.start(8000)
            raised = False
        except Exception:
            raised = True
        assert raised  # start() surfaces the error; make_ambience_mixer's caller catches it
    finally:
        os.remove(wav_path)
    print("ambience tests passed")


def _transcript_tests():
    bot = importlib.import_module("plivo_inbound_bot")
    # Plain user/assistant turns, in order, skipping anything else.
    text, n = bot.format_transcript([
        {"role": "developer", "content": "Greet the caller briefly."},
        {"role": "user", "content": "Hello"},
        {"role": "assistant", "content": "Namaste, Saroj Dental Clinic, kaise madad karoon?"},
        {"role": "tool", "content": "{...}"},
        {"role": "user", "content": "Mujhe appointment chahiye"},
    ])
    assert n == 3, n
    assert text == (
        "caller: Hello\n"
        "agent: Namaste, Saroj Dental Clinic, kaise madad karoon?\n"
        "caller: Mujhe appointment chahiye"
    ), text
    # content as a list of parts (universal LLMContext shape)
    text2, n2 = bot.format_transcript([
        {"role": "user", "content": [{"type": "text", "text": "Hi there"}]},
        {"role": "assistant", "content": [{"type": "text", "text": "Hello!"}, {"type": "image", "url": "x"}]},
    ])
    assert n2 == 2 and text2 == "caller: Hi there\nagent: Hello!", (text2, n2)
    # empty/blank/malformed entries are skipped, never raise
    text3, n3 = bot.format_transcript([
        None, "not a dict", {"role": "user", "content": ""}, {"role": "user"},
        {"content": "no role"}, {"role": "user", "content": 12345},
    ])
    assert n3 == 1 and text3 == "caller: 12345", (text3, n3)  # non-empty stringified content kept
    assert bot.format_transcript([]) == ("", 0)
    assert bot.format_transcript(None) == ("", 0)
    print("transcript tests passed")


def _llm_provider_tests():
    bot = importlib.import_module("plivo_inbound_bot")
    from pipecat.services.sarvam.llm import SarvamLLMService

    old = os.environ.pop("LLM_PROVIDER", None)
    try:
        # Default (unset) must be Sarvam -- never silently try a provider with no key configured.
        llm = bot.build_llm("test persona", "dummy-sarvam-key")
        assert isinstance(llm, SarvamLLMService), type(llm)

        # Explicit "sarvam" behaves the same as unset.
        os.environ["LLM_PROVIDER"] = "sarvam"
        assert isinstance(bot.build_llm("test persona", "dummy-sarvam-key"), SarvamLLMService)

        # An unrecognized value must fall back to Sarvam (logged as a warning), never crash and
        # never silently route to a provider nobody asked for.
        os.environ["LLM_PROVIDER"] = "not-a-real-provider"
        assert isinstance(bot.build_llm("test persona", "dummy-sarvam-key"), SarvamLLMService)

        # Selecting openai/gemini without the matching API key env var must raise clearly
        # (via need()), not fall back silently to Sarvam -- a misconfigured switch should be loud.
        for provider in ("openai", "gemini"):
            os.environ["LLM_PROVIDER"] = provider
            try:
                bot.build_llm("test persona", "dummy-sarvam-key")
                raised = False
            except Exception:
                raised = True
            assert raised, f"{provider} should raise without its API key configured"
    finally:
        if old is None:
            os.environ.pop("LLM_PROVIDER", None)
        else:
            os.environ["LLM_PROVIDER"] = old
    print("llm_provider tests passed")


if __name__ == "__main__":
    _slot_tests()
    _prompt_tests()
    _ambience_tests()
    _transcript_tests()
    _llm_provider_tests()


def _speech_tests():
    bot = importlib.import_module("plivo_inbound_bot")
    assert bot.english_numbers("12:00 PM, ₹500") == "twelve PM, five hundred rupees"
    english = [{"role": "user", "content": "I don't know Hindi, please talk in English"}]
    hindi = [{"role": "user", "content": "कल 4 बजे का booking कर दीजिए"}]
    assert bot.caller_speaks_english(english) and not bot.caller_speaks_english(hindi)
    state = {}
    assert bot.soften_ji("जी, बताइए।", state) == "जी, बताइए।"
    assert bot.soften_ji("जी, कल मिलते हैं। संजीव जी?", state) == "कल मिलते हैं। संजीव जी?"
    assert bot.silence_action({}) == "ask" and bot.silence_action({"done": True}) == "end"
    print("speech and hang-up tests passed")


_speech_tests()


def _language_tests():
    bot = importlib.import_module("plivo_inbound_bot")
    said = lambda *lines: [{"role": "user", "content": t} for t in lines]
    assert bot.caller_speaks_english([])
    assert bot.caller_speaks_english(said("Hello"))
    assert not bot.caller_speaks_english(said("मुझे booking करनी है"))
    assert not bot.caller_speaks_english(said("December को appointment book करनी है"))
    assert bot.caller_speaks_english(said("मुझे booking करनी है", "Can you tell me the price?"))
    assert not bot.caller_speaks_english(said("I want an appointment", "कल चार बजे"))
    assert not bot.caller_speaks_english(said("कल आना है", "Saturday", "okay"))
    text = bot.build_instruction("")
    assert "lock onto" not in text and "always open the call in English" in text
    print("language tests passed")


_language_tests()
