"""Official Pipecat/Plivo inbound starter shape, kept localhost-only.

The transport and serializer are created by Pipecat's create_transport(); this
file only serves the starter XML and hands the WebSocket to the bot.

Any caller may phone in. Protection comes from (1) Plivo signature validation,
(2) an optional caller allowlist, and (3) call limits in
call_limits.py (concurrency, per-caller rate, daily cap, maximum duration).
"""

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import re
import sys
import time
from xml.sax.saxutils import escape
from urllib.parse import parse_qs, parse_qsl, unquote, urlencode, urlsplit, urlunsplit

import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from starlette.responses import Response

from call_limits import CallLimiter, digits, mask, max_call_seconds

# What callers say, and their phone numbers, must not end up in the server log.
# Pipecat (loguru) prints speech at DEBUG; uvicorn prints each WebSocket URL, which carries the
# caller's number, at INFO. uvicorn sets up logging before importing this module, so these win.
logging.getLogger("uvicorn.error").setLevel(logging.WARNING)

# These Pipecat warnings quote what was said or heard: keep the warning, drop the quote.
_SPEECH_WARNINGS = ("non-JSON Sarvam message:", "not speaking [",
                    "parse function call arguments:", "Failed to parse JSON message:")


def _redact_speech(record):
    for marker in _SPEECH_WARNINGS:
        head, found, _ = record["message"].partition(marker)
        if found:
            record["message"] = f"{head}{marker} [redacted]"


try:
    from loguru import logger as _pipecat_logger
except ImportError:  # test environments without Pipecat
    pass
else:
    _pipecat_logger.remove()
    # diagnose=False: tracebacks must not print variable values (they can hold transcripts).
    _pipecat_logger.add(sys.stderr, level="INFO", backtrace=False, diagnose=False)
    _pipecat_logger.configure(patcher=_redact_speech)

load_dotenv(override=False)
log = logging.getLogger("afterhours.server")
limiter = CallLimiter()
app = FastAPI(title="AfterHours Plivo inbound starter")

# Spoken by Plivo (then the call is hung up) when a call is not admitted.
_REJECT_MESSAGES = {
    "busy": "Sorry, all our lines are busy right now. Please call again in a few minutes.",
    "caller_rate": "Sorry, we cannot take another call from this number right now. Please try again later.",
    "daily_cap": "Sorry, we cannot take your call right now. Please try again later.",
    "not_allowlisted": "Sorry, this line is not open to your number yet. Goodbye.",
    "unknown_number": "Sorry, this number is not in service. Goodbye.",
}


@app.get('/healthz')
async def healthz():
    return {'ok': True}


def _signature_is_valid(method: str, url: str, headers, params=None) -> bool:
    """Validate Plivo V3 signatures without adding another SDK dependency."""
    if os.getenv("PLIVO_VALIDATE_SIGNATURE", "true").lower() != "true":
        return True
    token = os.getenv("PLIVO_AUTH_TOKEN", "").strip()
    signature = headers.get("x-plivo-signature-v3")
    nonce = headers.get("x-plivo-signature-v3-nonce")
    if not token or not signature or not nonce:
        return False
    # Plivo signs the final request URI. For GET, query parameters are already
    # part of the URI; preserve their exact order from the incoming request.
    public_base = os.getenv("PUBLIC_BASE_URL", "").rstrip("/")
    if public_base:
        parsed = urlsplit(url)
        signed_url = (public_base.replace('https://', 'wss://', 1) if method.upper() == 'WS' else public_base) + (parsed.path or "/")
        if parsed.query:
            signed_url += "?" + parsed.query
    else:
        signed_url = url
    if method.upper() == 'WS':
        parts = urlsplit(signed_url)
        query = parse_qs(parts.query, keep_blank_values=True)
        pairs = [f'{key}={query[key][0]}' for key in sorted(query)]
        assembled = f'{parts.scheme}://{parts.netloc}{unquote(parts.path)}'
        if pairs:
            assembled += '?' + '&'.join(pairs)
        assembled += '.' + nonce
    else:
        parts = urlsplit(signed_url)
        query = parse_qs(parts.query, keep_blank_values=True)
        pairs = [f'{key}={query[key][0]}' for key in sorted(query)]
        assembled = f'{parts.scheme}://{parts.netloc}{unquote(parts.path)}'
        if method.upper() == 'POST' and params:
            assembled += '?' + '&'.join(pairs)
            if pairs:
                assembled += '.'
            assembled += ''.join(k + str(v) for k, v in sorted(params.items()))
        elif pairs:
            assembled += '?' + '&'.join(pairs)
        assembled += '.' + nonce
    expected = base64.b64encode(
        hmac.new(token.encode(), assembled.encode(), hashlib.sha256).digest()
    ).decode()
    return any(hmac.compare_digest(expected, candidate.strip()) for candidate in signature.split(","))


def _caller_data(request: Request) -> dict[str, str]:
    return {
        key: value
        for key, value in {
            "call_uuid": request.query_params.get("CallUUID", ""),
            "from": request.query_params.get("From", ""),
            "to": request.query_params.get("To", ""),
            "direction": request.query_params.get("Direction", "inbound"),
        }.items()
        if value
    }


def _caller_allowlist() -> set[str]:
    """Optional allowlist. If ALLOWED_CALLERS / ALLOWED_TEST_CALLER are both empty, every caller is allowed."""
    raw = f"{os.getenv('ALLOWED_CALLERS', '')},{os.getenv('ALLOWED_TEST_CALLER', '')}"
    return {digits(item) for item in raw.split(',') if digits(item)}


def _allowed_caller(number: str) -> bool:
    allowlist = _caller_allowlist()
    return not allowlist or digits(number) in allowlist


def _client_for(to_number: str) -> str | None:
    """Static routing: NUMBER_CLIENT_MAP override, else DEFAULT_CLIENT_ID (default 'saroj-dental')."""
    try:
        raw = json.loads(os.getenv('NUMBER_CLIENT_MAP', '').strip() or '{}')
    except json.JSONDecodeError:
        raw = {}
    mapping = {digits(k): str(v) for k, v in raw.items()} if isinstance(raw, dict) else {}
    if mapping:
        return mapping.get(digits(to_number))
    return os.getenv('DEFAULT_CLIENT_ID', 'saroj-dental').strip() or 'saroj-dental'


_CLINIC_CACHE: dict[str, tuple[float, str | None]] = {}
_CLINIC_TTL_FOUND = 60.0
_CLINIC_TTL_MISSING = 20.0


async def _resolve_client(to_number: str) -> str | None:
    """Find the clinic for the dialed number from the n8n dental_clinics table.

    Adding a clinic is one table row: no server change. Results are cached briefly.
    Without N8N_RESOLVE_URL, falls back to the static routing above.
    """
    url = os.getenv('N8N_RESOLVE_URL', '').strip()
    token = os.getenv('N8N_DENTAL_WEBHOOK_TOKEN', '').strip()
    if not url or not token:
        return _client_for(to_number)
    import httpx
    key = digits(to_number)
    now = time.monotonic()
    cached = _CLINIC_CACHE.get(key)
    if cached and cached[0] > now:
        return cached[1]
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.post(
                url, json={'To': to_number},
                headers={os.getenv('N8N_DENTAL_AUTH_HEADER', 'Authorization'): token})
        response.raise_for_status()
        data = response.json()
    except Exception as exc:  # network or n8n problem: keep serving from the last known answer
        log.warning("clinic_lookup_failed error=%s", type(exc).__name__)
        return cached[1] if cached else None
    client_id = str(data.get('client_id')) if data.get('ok') and data.get('client_id') else None
    _CLINIC_CACHE[key] = (now + (_CLINIC_TTL_FOUND if client_id else _CLINIC_TTL_MISSING), client_id)
    return client_id


def _polite_hangup(reason: str) -> Response:
    message = _REJECT_MESSAGES.get(reason, _REJECT_MESSAGES["daily_cap"])
    xml = (f'<?xml version="1.0" encoding="UTF-8"?>\n<Response>\n  <Speak>{escape(message)}</Speak>\n'
           '  <Hangup/>\n</Response>')
    return Response(content=xml, media_type="application/xml")


@app.api_route('/', methods=['GET', 'POST'])
async def answer(request: Request):
    """Answer a Plivo call with the audio stream; Plivo's hang-up notice arrives here too."""
    if os.getenv('VOICE_CALLS_ENABLED', 'false').lower() != 'true':
        raise HTTPException(status_code=503, detail='Voice sessions disabled pending verification')
    form = {
        key: values[0]
        for key, values in parse_qs((await request.body()).decode('utf-8'), keep_blank_values=True).items()
    } if request.method == 'POST' else {}
    if not _signature_is_valid(request.method, str(request.url), request.headers, form):
        raise HTTPException(status_code=403, detail="Invalid Plivo signature")
    from_number = form.get('From') or request.query_params.get('From', '')
    to_number = form.get('To') or request.query_params.get('To', '')
    call_uuid = form.get('CallUUID') or request.query_params.get('CallUUID', '')
    if (form.get('Event') or request.query_params.get('Event', '')).lower() == 'hangup':
        # Plivo's Hangup URL is this same address. This says a call has ended: free its slot
        # if it is still held, and do not count it as a new call.
        limiter.release(call_uuid)
        log.info("call_ended from=%s active=%d", mask(from_number), limiter.active_count())
        return Response(content='<?xml version="1.0" encoding="UTF-8"?>\n<Response></Response>',
                        media_type="application/xml")
    client_id = await _resolve_client(to_number)
    if client_id is None:
        log.warning("call_rejected reason=unknown_number to=%s", mask(to_number))
        return _polite_hangup("unknown_number")
    if not _allowed_caller(from_number):
        log.info("call_rejected reason=not_allowlisted from=%s", mask(from_number))
        return _polite_hangup("not_allowlisted")
    admitted, reason = limiter.admit(call_uuid or f"answer-{time.time()}", from_number)
    if not admitted:
        log.warning("call_rejected reason=%s from=%s active=%d", reason, mask(from_number), limiter.active_count())
        return _polite_hangup(reason)
    log.info("call_admitted from=%s to=%s client=%s active=%d", mask(from_number), mask(to_number),
             client_id, limiter.active_count())
    # Deliberately use the request host and localhost-only server. The returned
    # XML is only useful after the user separately configures an HTTPS/WSS URL.
    host = request.headers.get("host", "127.0.0.1:7860")
    public_base = os.getenv("PUBLIC_BASE_URL", "").rstrip("/")
    stream_url = (
        public_base.replace("https://", "wss://", 1).replace("http://", "ws://", 1) + "/ws"
        if public_base
        else f"wss://{host}/ws"
    )
    stream_parts = urlsplit(stream_url)
    stream_query = dict(parse_qsl(stream_parts.query, keep_blank_values=True))
    stream_query.update({
        "client_id": client_id,
        "call_uuid": call_uuid,
        "from": from_number,
        "to": to_number,
        "direction": form.get('Direction') or request.query_params.get("Direction", "inbound"),
    })
    stream_query = {key: value for key, value in stream_query.items() if value}
    stream_url = urlunsplit((
        stream_parts.scheme, stream_parts.netloc, stream_parts.path,
        urlencode(stream_query), stream_parts.fragment,
    ))
    xml = f'''<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Stream bidirectional="true" audioTrack="inbound" keepCallAlive="true" contentType="audio/x-mulaw;rate=8000">
    {escape(stream_url)}
  </Stream>
</Response>'''
    return Response(content=xml, media_type="application/xml")


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    if os.getenv('VOICE_CALLS_ENABLED', 'false').lower() != 'true':
        await websocket.close(code=1008, reason='Voice sessions disabled')
        return
    if not _signature_is_valid(
        "WS", str(websocket.url), websocket.headers
    ):
        await websocket.close(code=1008, reason="Invalid Plivo signature")
        return
    from_number = websocket.query_params.get('from', '')
    if not _allowed_caller(from_number):
        await websocket.close(code=1008, reason='Caller not authorized')
        return
    # Same slot as the answer webhook when call_uuid matches (idempotent); a
    # direct WebSocket without a prior answer is admitted or refused here.
    slot = websocket.query_params.get('call_uuid', '') or f"ws-{id(websocket)}"
    admitted, reason = limiter.admit(slot, from_number, connected=True)
    if not admitted:
        log.warning("ws_rejected reason=%s from=%s", reason, mask(from_number))
        await websocket.close(code=1008, reason='Call limit reached')
        return
    await websocket.accept()
    from pipecat.runner.types import WebSocketRunnerArguments
    from plivo_inbound_bot import bot

    args = WebSocketRunnerArguments(websocket=websocket)
    args.handle_sigint = False
    # The official runner owns media/DTMF/clearAudio handling. The metadata is
    # also available to the bot for receptionist personalization and auditing.
    websocket.scope["afterhours_caller"] = {
        key: websocket.query_params.get(key, "")
        for key in ("client_id", "from", "to", "call_uuid", "direction")
    }
    try:
        await asyncio.wait_for(bot(args), timeout=max_call_seconds())
    except asyncio.TimeoutError:
        log.warning("call_time_limit seconds=%d from=%s", max_call_seconds(), mask(from_number))
        try:
            await websocket.close(code=1000, reason='Maximum call length reached')
        except Exception:  # socket may already be closed by Plivo
            pass
    except WebSocketDisconnect:
        return
    finally:
        limiter.release(slot)


if __name__ == "__main__":
    print("Local-only server: http://127.0.0.1:7860 (not publicly reachable)")
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("PORT", "7860")))
