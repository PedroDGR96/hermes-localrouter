#!/bin/bash
# Pushes new garage-ops commits to the GitHub backup. Safe to run often.
LIVE="/home/pedrp/Área de trabalho/Traycer Workspace/garage-ops"
LOG="/home/pedrp/hermes/garage-autopush.log"
cd "$LIVE" || exit 0
git fetch origin -q 2>>"$LOG" || { echo "$(date '+%F %T') fetch failed (offline?)" >> "$LOG"; exit 0; }
ahead=$(git rev-list --count origin/main..main 2>/dev/null) || exit 0
[ "$ahead" -gt 0 ] || exit 0
if git push -q origin main 2>>"$LOG"; then
  echo "$(date '+%F %T') pushed $ahead commit(s), HEAD=$(git rev-parse --short HEAD)" >> "$LOG"
else
  echo "$(date '+%F %T') PUSH FAILED ($ahead pending)" >> "$LOG"
fi
