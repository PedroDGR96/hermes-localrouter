#!/bin/bash
export HERMES_AUTO_START_LOOP=true
export LOOP_REPO="/home/pedrp/Desktop/foodtruck-ops-v2"
export FINDINGS_FILE="/home/pedrp/.traycer/epics/68bb2427-71ad-4564-b56d-086c308107d1/artifacts/b4-vertical-namespace/loop-findings.md"
export HERMES_RAID0_EXCLUDE_MODELS="qwopus3.5-2b-v3"
# Roles are ELASTIC: built-in preference lists assign each role to the best
# online machine and rebind on every iteration (failover is automatic).
# Optional overrides:
#   <ROLE>_BACKEND="mi50,rtx5050,rx6600"   custom machine preference list
#   <ROLE>_MODEL="some-model"              pin a role to an exact model
cd "/home/pedrp/Área de trabalho/hermes-localrouter-main"
exec .venv/bin/python main.py
