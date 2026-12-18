# After Hours AI voice agent

Phone agent for clinics (Plivo -> Pipecat server on AWS Mumbai -> n8n backend).

- `app/` the code that runs on the server (plus its tests). No secrets here; keys live in the server's settings file.
- `updater/` the pull-based auto-update that runs on the server: every minute it fetches `main`, runs the tests,
  waits until no call is live, installs, health-checks, and rolls back automatically on failure.

Change flow: commit to `main` -> the server updates itself within about a minute.
