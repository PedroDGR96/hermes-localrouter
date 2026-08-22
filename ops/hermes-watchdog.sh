#!/bin/bash
# WD-1: Hermes loop watchdog.
# Kills the loop process when it is provably stuck so systemd Restart=always
# revives it with fresh state. Never touches a healthy loop.
set -u
HERMES_DIR="/home/pedrp/Área de trabalho/hermes-localrouter-main"
LOG="$HERMES_DIR/activity.log"
WD_LOG="$HERMES_DIR/watchdog.log"
STOP_F="$HERMES_DIR/stop"
STALL_SECS=1800   # 30 min without ANY log line = stuck (LLM calls can be long)

note() { echo "$(date '+%F %T') $*" >> "$WD_LOG"; }

# Operator kill switch: if the stop file exists, hands off.
[ -e "$STOP_F" ] && exit 0

PIDS=$(pgrep -f "python mai[n]\.py" || true)

if [ -z "$PIDS" ]; then
    # No process at all. systemd should have restarted it; if we get here the
    # unit likely hit its start-limit. We cannot `systemctl start` without
    # root — record loudly so morning review sees it.
    note "CRITICAL: no loop process running (possible start-limit hit) - manual action needed"
    exit 0
fi

# Frozen processes (SIGSTOP'd / T state): kill immediately, any mtime.
for pid in $PIDS; do
    state=$(ps -o stat= -p "$pid" 2>/dev/null | cut -c1)
    if [ "$state" = "T" ]; then
        note "killed FROZEN process pid=$pid (state T)"
        kill -CONT "$pid" 2>/dev/null
        kill -TERM "$pid" 2>/dev/null
    fi
done

# Stall detection: no new activity lines within STALL_SECS.
NOW=$(date +%s)
MTIME=$(stat -c %Y "$LOG" 2>/dev/null || echo "$NOW")
AGE=$(( NOW - MTIME ))
if [ "$AGE" -gt "$STALL_SECS" ]; then
    note "stall detected (${AGE}s silent) - TERM loop to trigger systemd restart"
    pkill -TERM -f "python mai[n]\.py"
fi
