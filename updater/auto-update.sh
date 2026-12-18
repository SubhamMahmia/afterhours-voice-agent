#!/usr/bin/env bash
# Pull-based auto-update for the After Hours voice agent. Runs every minute from a systemd timer.
# Safe by design: tests first, waits for a quiet moment (no live call), health-checks, rolls back on failure.
set -uo pipefail
UPD=${UPD:-/opt/afterhours-updater}
APP=${APP:-/opt/afterhours}
REPO_URL=${REPO_URL:-git@github.com:SubhamMahmia/afterhours-voice-agent.git}
BRANCH=${BRANCH:-main}
FILES="plivo_inbound_server.py plivo_inbound_bot.py date_normalization.py call_limits.py"
REPO_DIR="$UPD/repo"; STATE="$UPD/deployed_commit"; FAILED="$UPD/failed_commit"
export GIT_SSH_COMMAND="ssh -i $UPD/deploy_key -o IdentitiesOnly=yes -o UserKnownHostsFile=$UPD/known_hosts -o StrictHostKeyChecking=yes"
# Test with the SAME Python environment the live agent runs in (it already has every package the
# app needs, e.g. numpy via Pipecat), never the bare system python3, which has none of that.
TEST_PY="$APP/.venv/bin/python3"
[ -x "$TEST_PY" ] || TEST_PY=python3
log(){ logger -t afterhours-update "$*" 2>/dev/null || true; echo "$(date -u +%FT%TZ) $*"; }
active_calls(){ if [ -n "${CALLS_CMD:-}" ]; then eval "$CALLS_CMD"; else ss -Htn state established '( sport = :7860 )' 2>/dev/null | wc -l; fi; }
restart_service(){ if [ -n "${RESTART_CMD:-}" ]; then eval "$RESTART_CMD"; else systemctl restart afterhours; fi; }
healthy(){ if [ -n "${HEALTH_CMD:-}" ]; then eval "$HEALTH_CMD"; else
  [ "$(systemctl is-active afterhours)" = active ] && curl -sf -m 5 http://127.0.0.1:7860/healthz | grep -q '"ok":true' \
  && [ "$(curl -s -o /dev/null -w '%{http_code}' -m 5 -X POST http://127.0.0.1:7860/)" = 403 ]; fi; }

exec 9>"$UPD/lock"; flock -n 9 || exit 0
if [ ! -d "$REPO_DIR/.git" ]; then
  git clone --quiet --branch "$BRANCH" "$REPO_URL" "$REPO_DIR" 2>/dev/null || { log "clone not possible yet (is the deploy key added on GitHub?)"; exit 0; }
fi
cd "$REPO_DIR" || exit 0
git fetch --quiet origin "$BRANCH" 2>/dev/null || { log "fetch failed"; exit 0; }
NEW=$(git rev-parse "origin/$BRANCH"); CUR=$(cat "$STATE" 2>/dev/null || echo none)
[ "$NEW" = "$CUR" ] && exit 0
[ "$NEW" = "$(cat "$FAILED" 2>/dev/null || true)" ] && exit 0
git checkout -q --force "$NEW" || { log "checkout failed"; exit 0; }
for f in $FILES; do [ -f "app/$f" ] || { log "REFUSED $NEW: app/$f missing"; echo "$NEW" > "$FAILED"; exit 0; }; done

T=$(mktemp -d); cp app/*.py "$T"/
( cd "$T" && for f in $FILES; do "$TEST_PY" -c "import ast,sys; ast.parse(open('$f').read())" || exit 1; done
  for t in test_*.py; do [ -f "$t" ] && { "$TEST_PY" "$t" >/dev/null 2>&1 || { echo "FAILED $t"; exit 1; }; }; done ) > "$T/result.txt" 2>&1
if [ $? -ne 0 ]; then log "REFUSED $NEW: checks failed ($(tr '\n' ' ' < "$T/result.txt"))"; echo "$NEW" > "$FAILED"; rm -rf "$T"; exit 0; fi
rm -rf "$T"

if [ "$(active_calls)" -gt 0 ]; then log "update $NEW waiting: a call is in progress"; exit 0; fi

B="$APP/backup-auto-$(date +%Y%m%d-%H%M%S)"; mkdir -p "$B"
for f in $FILES; do [ -f "$APP/$f" ] && cp -p "$APP/$f" "$B/$f"; done
for f in $FILES; do
  mode=640; [ "$f" = plivo_inbound_server.py ] && mode=600
  install -o "${APP_USER:-afterhours}" -g "${APP_USER:-afterhours}" -m $mode "app/$f" "$APP/$f" 2>/dev/null || install -m $mode "app/$f" "$APP/$f"
done
restart_service; sleep "${SETTLE:-8}"
if healthy; then
  echo "$NEW" > "$STATE"; rm -f "$FAILED"; log "DEPLOYED $NEW"
  ls -dt "$APP"/backup-auto-* 2>/dev/null | tail -n +6 | xargs -r rm -rf
else
  for f in $FILES; do [ -f "$B/$f" ] && cp -p "$B/$f" "$APP/$f"; done
  restart_service; echo "$NEW" > "$FAILED"; log "ROLLED BACK: $NEW failed its health check; previous version restored"
fi
