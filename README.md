# After Hours AI voice agent

Phone agent for clinics (Plivo -> Pipecat server on AWS Mumbai -> n8n backend).

- `app/` the code that runs on the server (plus its tests). No secrets here; keys live in the server's settings file.
- `updater/` the pull-based auto-update that runs on the server: every minute it fetches `main`, runs the tests,
  waits until no call is live, installs, health-checks, and rolls back automatically on failure.

Change flow: commit to `main` -> the server updates itself within about a minute.

## Dental voice configuration

The dental receptionist uses Plivo Koyal. The app defaults to Ritika, but an
explicit `PLIVO_TTS_VOICE` in the service environment takes precedence. The
active dental deployment was verified with Ritika:

```dotenv
PLIVO_TTS_VOICE=Hiqcy02wuf8a4sCMcdNO
```

Keep actual service environment files and credentials off GitHub. After changing
this setting, restart only when the service has no active calls, check
`/healthz`, and confirm the running process sees the intended voice. A health
check does not verify call audio; make a controlled test call before recording
a client demo.
