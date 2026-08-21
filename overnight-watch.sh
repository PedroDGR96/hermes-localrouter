#!/bin/bash
# Overnight watchdog: checks loop every 5 min, restarts if crashed/stopped
# Also monitors router health and restarts if dead
LOOP_DIR="/home/pedrp/Área de trabalho/hermes-localrouter-main"
LOG="$LOOP_DIR/overnight-watch.log"
ROUTER_PID_FILE="$LOOP_DIR/.router.pid"

ts() { date '+%Y-%m-%d %H:%M:%S'; }

log() { echo "$(ts) $*" >> "$LOG"; echo "$(ts) $*"; }

restart_router() {
    log "RESTARTING ROUTER..."
    # kill existing
    pkill -f "python main.py" 2>/dev/null
    sleep 3
    cd "$LOOP_DIR" && nohup .venv/bin/python main.py > /tmp/hermes-router.log 2>&1 &
    echo $! > "$ROUTER_PID_FILE"
    log "Router restarted PID=$!"
    sleep 15  # wait for model discovery
}

start_loop() {
    log "STARTING LOOP..."
    rm -f "$LOOP_DIR/stop"
    curl -s -X POST localhost:8000/loop/start \
      -H 'Content-Type: application/json' \
      -d '{"repo":"/home/pedrp/Área de trabalho/Traycer Workspace/foodtruck-ops"}' >> "$LOG" 2>&1
    log "Loop start command sent"
}

check_and_restart() {
    # 1. Check router health
    health=$(curl -s --max-time 5 localhost:8000/health 2>/dev/null)
    if [ -z "$health" ]; then
        log "ROUTER DOWN - restarting"
        restart_router
        start_loop
        return
    fi

    # 2. Check loop status
    status=$(curl -s --max-time 5 localhost:8000/loop/status 2>/dev/null)
    if [ -z "$status" ]; then
        log "LOOP STATUS UNAVAILABLE"
        return
    fi

    running=$(echo "$status" | python3 -c "import sys,json; print(json.load(sys.stdin).get('running',False))" 2>/dev/null)
    iteration=$(echo "$status" | python3 -c "import sys,json; print(json.load(sys.stdin).get('iteration',0))" 2>/dev/null)
    detail=$(echo "$status" | python3 -c "import sys,json; print(json.load(sys.stdin).get('detail','')[:100])" 2>/dev/null)

    log "status: running=$running iteration=$iteration detail=$detail"

    if [ "$running" = "False" ] || [ "$running" = "false" ]; then
        log "LOOP STOPPED - restarting"
        start_loop
    fi
}

log "=== Overnight watchdog started ==="
while true; do
    check_and_restart
    sleep 300  # check every 5 minutes
done
