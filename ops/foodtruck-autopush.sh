#!/bin/bash
# WD-2: foodtruck-ops-v2 autopush. Push loop-committed work to origin so an
# overnight machine loss costs nothing. Push-only, never force.
set -u
REPO="/home/pedrp/Desktop/foodtruck-ops-v2"
LOG="/home/pedrp/.local/state/foodtruck-autopush.log"
mkdir -p "$(dirname "$LOG")"

note() { echo "$(date '+%F %T') $*" >> "$LOG"; }

cd "$REPO" || { note "ERROR: cannot cd $REPO"; exit 1; }
git fetch origin main --quiet 2>/dev/null

AHEAD=$(git rev-list --count origin/main..main 2>/dev/null || echo 0)
[ "$AHEAD" -eq 0 ] && exit 0

# Only push a clean, fast-forwardable state; never fight a divergence.
DIVERGED=$(git rev-list --count main..origin/main 2>/dev/null || echo 0)
if [ "$DIVERGED" -ne 0 ]; then
    note "SKIP: diverged (ahead=$AHEAD behind=$DIVERGED) - manual review needed"
    exit 0
fi

if git push origin main --tags --quiet 2>>"$LOG"; then
    note "pushed $AHEAD commit(s): $(git log --oneline "-$AHEAD" | tail -1) .. $(git log --oneline -1)"
else
    note "ERROR: push failed (ahead=$AHEAD)"
fi
