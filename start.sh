#!/bin/bash
export HERMES_AUTO_START_LOOP=true
export LOOP_REPO="/home/pedrp/Desktop/foodtruck-ops-v2"
export FINDINGS_FILE="/home/pedrp/Desktop/foodtruck-ops-v2/loop-findings.md"
# Full URL (with sslmode=require) so the loop's rspec gate connects over TLS.
# foodtruck's profile gate_cmd pins its own DATABASE_URL (foodtruck_ops_test);
# TEST_DB is only the loop's fallback and the medical/garage-ops gate overrides.
# The foodtruck-ops-v2 suite enforces SimpleCov >=95 overall AND per-file.
# Prior foodtruck state: state_home_pedrp_Desktop_foodtruck_ops_v2.json (iter 4842).
# Old medical target (resume later): /home/pedrp/Desktop/medical-ops @ PRIORITIES-MEDICAL.md.
export TEST_DB="postgresql://app:app@db:5432/foodtruck_ops_test?sslmode=require"
export HERMES_RAID0_EXCLUDE_MODELS="qwopus3.5-2b-v3"
# LAN discovery must stay OFF: the three machines (.172 mi50, .85 rtx5050,
# .245 rx6600) are statically configured below/behind. Discovery otherwise
# re-registers .172's LAN IP (192.168.0.172) as a phantom 'cachyos-x8664'
# server, duplicating the same GPU and sabotaging the executor's routing.
export HERMES_DISCOVERY_ENABLED=false
# Belt-and-braces: even if discovery were flipped back on, never register the
# mi50 box (.172) again via its LAN-facing alias (it is the static 'mi50').
export HERMES_DISCOVERY_EXCLUDE_IPS="192.168.0.172"
export HERMES_DISCOVERY_EXCLUDE_HOSTNAMES="cachyos-x8664"
# Model layout (updated 2026-09-02 — rx6600 moved to the light 2b):
#   rtx5050 (.85) = qwen3.8-distilled-4b-npu2   (fast: ~310 tok/s, conc 4) -> PLANNER (priority)
#   rx6600  (.245) = qwen3.8-2b-qwopus-agent-merge (slow: ~45 tok/s)      -> REVIEWER (least demanding)
#   mi50    (.172) = qwen3.8-20b-minitron-i1    (executor)
# PLANNER is pinned to the 4b -> routes through the router, which now serves
# that model from rtx5050 ONLY (rx6600 no longer hosts the 4b), so the hot
# path never touches the slow box. REVIEWER is steered to rx6600 (BACKEND,
# not pinned) so the light role rides the slow box directly via its 2b; if
# rx6600's 2b fails, reviewer escalates to the next online machine.
# PLANNER unpinned 2026-09-06: the 4b live only on rtx5050 (.85, offline).
# Force planner onto mi50 so it uses the single loaded Q6_K (with .85 down the
# elastic resolution lands planner on rx6600's 2b, which emits unparseable
# plans and stalls planning). Planner+executor share .172's ONE loaded model in
# sequential phases — no second load, no VRAM oversubscription.
# export PLANNER_MODEL="qwen3.8-distilled-4b-npu2"
export PLANNER_BACKEND="mi50"
export REVIEWER_BACKEND="rx6600"
# Executor is ELASTIC: NOT pinned to a specific model. It resolves to whatever
# LLM is currently LOADED on the executor's machine (mi50/.172) and rebinds on
# every iteration, so we never fight a 400 from a stale/absent hard-pinned GGUF,
# and we can swap executor models by loading a different one in LM Studio without
# touching the loop. pick_model prefers the biggest loaded brain (see
# ROLE_MODEL_HINTS in loop.py: "24b" first), else the first loaded model. Only
# keep ONE model loaded on .172 at a time — two loaded models fight over the
# single GPU and stalls both.
# OLD (replaced): export EXECUTOR_MODEL="qwen3.6-35b-a3b-reap-48-v2"
# Roles are ELASTIC for the executor: the preference list binds it to the best
# online machine and rebinds on every iteration (failover is automatic).
# Optional overrides:
#   <ROLE>_BACKEND="mi50,rtx5050,rx6600"   custom machine preference list
#   <ROLE>_MODEL="some-model"              pin a role to an exact model
cd "/home/pedrp/Área de trabalho/hermes-localrouter-main"
exec .venv/bin/python main.py
