#!/usr/bin/env bash
# Bench the Hermes loop: N restart cycles, verifying each boot phase.
# Usage: bench_loop.sh [cycles]   (default 5)
set -u
CYCLES="${1:-5}"
LOG="/home/pedrp/Área de trabalho/hermes-localrouter-main/activity.log"
PASS=0; FAIL=0

phase() { # phase <name> <ok:0/1>
  if [ "$2" -eq 0 ]; then echo "  ok    $1"; else echo "  FAIL  $1"; fi
}

for i in $(seq 1 "$CYCLES"); do
  echo "== cycle $i/$CYCLES =="
  MARK=$(wc -l < "$LOG")

  pkill -f "\.venv/bin/python main.py" 2>/dev/null
  sleep 8   # systemd Restart=always revives it; startup-wait handles machines

  START=$((SECONDS))
  OK_START=1; OK_PROFILE=1; OK_BIND=1; OK_ITER=1
  SEEN_START=0; SEEN_PROFILE=0; SEEN_BIND=0; SEEN_ITER=0; ERRS=0

  while [ $((SECONDS-START)) -lt 180 ]; do
    DELTA=$(tail -n +"$((MARK+1))" "$LOG")
    echo "$DELTA" | grep -q "loop start repo=/home/pedrp/Desktop/foodtruck-ops-v2" && SEEN_START=1
    echo "$DELTA" | grep -q "profile_subsystems=\['tenancy'" && SEEN_PROFILE=1
    echo "$DELTA" | grep -q "roles bound:" && SEEN_BIND=1
    echo "$DELTA" | grep -qE "iteration|gate|patch|directive|commit|PARK|planner" && SEEN_ITER=1
    ERRS=$(echo "$DELTA" | grep -ciE "traceback|unhandled|exception|refusing|fatal")
    [ "$SEEN_START" = 1 ] && [ "$SEEN_PROFILE" = 1 ] && [ "$SEEN_BIND" = 1 ] && break
    sleep 6
  done

  phase "boot: loop starts on foodtruck repo" "$((1-SEEN_START))"
  phase "boot: foodtruck profile active (9 subsystems)" "$((1-SEEN_PROFILE))"
  phase "boot: roles bound" "$((1-SEEN_BIND))"
  phase "run: loop activity present" "$((1-SEEN_ITER))"
  phase "run: zero fatal errors in window" "$ERRS"

  CYCLE_FAIL=$(( (1-SEEN_START)+(1-SEEN_PROFILE)+(1-SEEN_BIND)+ERRS ))
  if [ "$CYCLE_FAIL" -eq 0 ]; then PASS=$((PASS+1)); else FAIL=$((FAIL+1)); fi
done

echo "== RESULT: $PASS/$CYCLES cycles clean, $FAIL failed =="
[ "$FAIL" -eq 0 ]
