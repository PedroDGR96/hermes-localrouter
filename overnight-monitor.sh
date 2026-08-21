#!/bin/bash
# Overnight loop monitor - checks every 5 minutes
# Run in background: nohup bash overnight-monitor.sh &

ROOT="/home/pedrp/Área de trabalho/hermes-localrouter-main"
REPO="/home/pedrp/Área de trabalho/Traycer Workspace/foodtruck-ops"
ROUTER="http://localhost:8000"
LOG="$ROOT/overnight-monitor.log"
INTERVAL=300  # 5 minutes

echo "[$(date '+%Y-%m-%d %H:%M:%S')] Monitor started" >> "$LOG"

while true; do
    # Check if loop is running
    STATUS=$(curl -s --max-time 5 "$ROUTER/loop/status" 2>/dev/null)
    RUNNING=$(echo "$STATUS" | python3 -c "import sys,json; print(json.load(sys.stdin).get('running', False))" 2>/dev/null)
    
    if [ "$RUNNING" != "True" ]; then
        echo "[$(date '+%Y-%m-%d %H:%M:%S')] Loop not running - starting..." >> "$LOG"
        curl -s --max-time 10 "$ROUTER/loop/start" >> "$LOG" 2>&1
        echo "" >> "$LOG"
        sleep 30
    fi
    
    # Check iteration progress
    ITER=$(cat "$ROOT/state.json" 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('iteration', 0))" 2>/dev/null)
    FAILS=$(cat "$ROOT/state.json" 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('consecutive_failures', 0))" 2>/dev/null)
    
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] iteration=$ITER fails=$FAILS" >> "$LOG"
    
    # Emergency stop if too many failures
    if [ "$FAILS" -gt 10 ] 2>/dev/null; then
        echo "[$(date '+%Y-%m-%d %H:%M:%S')] TOO MANY FAILURES ($FAILS) - stopping loop" >> "$LOG"
        curl -s --max-time 10 "$ROUTER/loop/stop" >> "$LOG" 2>&1
        touch "$ROOT/stop"
        break
    fi
    
    # Check if stop file exists
    if [ -f "$ROOT/stop" ]; then
        echo "[$(date '+%Y-%m-%d %H:%M:%S')] Stop file detected - stopping" >> "$LOG"
        curl -s --max-time 10 "$ROUTER/loop/stop" >> "$LOG" 2>&1
        break
    fi
    
    sleep $INTERVAL
done

echo "[$(date '+%Y-%m-%d %H:%M:%S')] Monitor exiting" >> "$LOG"
