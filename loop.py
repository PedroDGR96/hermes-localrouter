#!/usr/bin/env python3
"""Autonomous model loop for garage-ops.

Planner (qwen3.8-2b) chooses a mode + small task each iteration.
Executor (qwen3.8-2b) produces findings/diffs.
Reviewer (qwopus3.5-2b-v3) gates quality.
The daemon does the mechanical work (git, file reads, test gates).

RAID 0 is handled automatically by the Hermes router: when a model lives on
multiple servers, requests are round-robin striped across them. No manual
RAID0_URL_A/B config needed.

Modes: audit (read-only analysis), patch (fix with test gate), demo
(demo-data improvements), watch (regression/drift checks). Any failure or
risky signal falls back to read-only audit mode.

Completion criterion: the loop audits the required subsystems (SURFACE) and exits when every one is
done — "clean" (2 audits found nothing wrong) or "documented" (up to 3 audits still found issues,
findings recorded, best-effort patches exhausted). Progress lives in state.json so an outage mid-run
resumes without losing work. If a model machine is down (planner -> deterministic fallback,
reviewer -> no review, executor -> wait), the loop keeps going or waits and resumes.

Kill switch: create <ROOT>/stop (e.g. /tmp/opencode/model-loop/stop).

Runs inside the Hermes router: all LLM calls route through localhost:8000 for
automatic failover, concurrency limits, and model discovery.
"""
import asyncio
import difflib
import json
import os
import re
import subprocess
import time
from pathlib import Path

import httpx

REPO = Path(os.environ.get("LOOP_REPO", "/home/pedrp/Área de trabalho/Traycer Workspace/garage-ops"))
ROOT = Path(__file__).resolve().parent
ROUTER_URL = os.environ.get("ROUTER_URL", "http://localhost:8000/v1/chat/completions")
PLANNER_MODEL = os.environ.get("PLANNER_MODEL")
EXECUTOR_MODEL = os.environ.get("EXECUTOR_MODEL")
REVIEWER_MODEL = os.environ.get("REVIEWER_MODEL")

# Roles are ELASTIC: by default each role walks a preference list of machines
# (see DEFAULT_PREFS below) and binds to the first one that is online, using
# whatever model that machine has. One machine online → it serves every role;
# two online → heavy and light roles split; a machine going down mid-run is
# picked up by the survivors on the next iteration. <ROLE>_BACKEND may
# override the preference list (comma-separated machine keys); an explicit
# <ROLE>_MODEL always wins and routes through the router.

PLANNER_URL = ROUTER_URL
EXECUTOR_URL = ROUTER_URL
REVIEWER_URL = ROUTER_URL

# The loop calls back into its own router process over localhost. If the
# router has HERMES_API_KEY set (e.g. it's reachable beyond localhost, since
# it binds 0.0.0.0), that endpoint requires auth — without sending it here,
# every loop LLM call gets a silent 401 and the loop deadlocks forever on
# "executor DOWN" retries. LOOP_API_KEY lets you override independently;
# otherwise it defaults to the same key the router itself uses (same process).
LOOP_API_KEY = os.environ.get("LOOP_API_KEY") or os.environ.get("HERMES_API_KEY")

EXECUTOR_CTX_TOKENS = 165_000
EXECUTOR_FEED_CHARS = int(EXECUTOR_CTX_TOKENS * 0.4 * 4)
EXECUTOR_FILE_CHARS = int(EXECUTOR_FEED_CHARS / 6)
# State is scoped per target repo so switching LOOP_REPO (e.g. garage -> foodtruck)
# never resumes another repo's iteration counter or pending targets.
STATE_F = ROOT / ("state_%s.json" % re.sub(r"[^A-Za-z0-9]+", "_", str(REPO)).strip("_")[-48:])
ACTIVITY_F = ROOT / "activity.log"
STOP_F = ROOT / "stop"
FINDINGS_F = Path(os.environ.get(
    "FINDINGS_FILE",
    "/home/pedrp/.traycer/epics/68bb2427-71ad-4564-b56d-086c308107d1/artifacts/merge-t11-into-main/loop-findings.md"))
COOLDOWN = float(os.environ.get("LOOP_COOLDOWN", "30"))
MAX_ITER = int(os.environ.get("LOOP_MAX_ITERATIONS", "0"))  # 0 = forever
BACKOFF_SCHEDULE = [60, 120, 300, 600]

TEST_DB = os.environ.get("TEST_DB", "postgresql://app:app@db:5432/foodtruck_ops_test_t13")

FORBIDDEN = ("db/structure.sql", "Gemfile.lock", "Gemfile", "AGENTS.md",
             ".simplecov", "spec/spec_helper.rb", "spec/rails_helper.rb",
             "config/", "db/migrate/", "db/seeds.rb")
ALLOWED = ("app/", "spec/", "lib/", "bin/demo-data.rb", "config/routes.rb")

# ----------------------------------------------------------------------
# PROJECT PROFILES
# ----------------------------------------------------------------------

PROFILES = {
    "/home/pedrp/Área de trabalho/Traycer Workspace/garage-ops": {
        "subsystems": {
            "order-lifecycle": [
                "app/services/order_lifecycle.rb", "app/services/order_service.rb",
                "app/models/order.rb", "app/models/order_event.rb"],
            "cart-checkout": [
                "app/services/order_cart.rb", "app/models/order_item.rb",
                "app/models/order_item_addon.rb"],
            "menu-catalog": [
                "app/services/menu_query.rb", "app/models/category.rb",
                "app/models/product.rb", "app/models/product_variant.rb",
                "app/models/product_addon.rb", "app/models/product_addon_group.rb"],
            "cash-register": [
                "app/services/cash_register_service.rb", "app/services/cash_register_ledger.rb",
                "app/services/business_day.rb", "app/models/cash_register.rb",
                "app/models/cash_movement.rb"],
            "payments": [
                "app/models/payment.rb", "app/integrations/payment_gateway.rb",
                "app/integrations/mock_payment_gateway.rb"],
            "daily-reports": [
                "app/services/daily_report.rb"],
            "integrations": [
                "app/models/integration_setting.rb", "app/integrations/fiscal_provider.rb",
                "app/integrations/maps_provider.rb", "app/integrations/marketplace_provider.rb",
                "app/integrations/messaging_provider.rb"],
            "tenancy-rls": [
                "lib/tenancy.rb", "app/models/concerns/business_scoped.rb",
                "app/models/concerns/tenant_child.rb", "app/models/business.rb"],
            "auth-users": [
                "app/models/user.rb", "app/models/token.rb", "app/models/current.rb",
                "app/controllers/authenticated_controller.rb"],
            "customers-delivery": [
                "app/models/customer.rb", "app/services/customer_history.rb",
                "app/models/delivery.rb", "app/models/delivery_address.rb"],
            "audit-log": [
                "app/models/audit_log.rb"],
            "web-surface": [
                "app/controllers/orders_controller.rb", "app/controllers/cash_registers_controller.rb",
                "app/controllers/menu_controller.rb", "app/controllers/kitchen_controller.rb",
                "app/controllers/pos_controller.rb", "app/controllers/daily_reports_controller.rb"],
        },
        "gate_cmd": [
            ["docker", "compose", "--profile", "test", "run", "--rm",
             "-e", "RAILS_ENV=test", "-e", "LANG=en_US.UTF-8", "test",
             "bundle", "exec", "rubocop"],
            ["docker", "compose", "--profile", "test", "run", "--rm",
             "-e", f"DATABASE_URL={os.environ.get('TEST_DB', 'postgresql://app:app@db:5432/foodtruck_ops_test_t13')}",
             "-e", "RAILS_ENV=test", "-e", "LANG=en_US.UTF-8", "test",
             "bundle", "exec", "rspec"],
        ],
        "priorities_file": Path(__file__).resolve().parent / "PRIORITIES.md",
    },
    "/home/pedrp/Desktop/foodtruck-ops-v2": {
        "subsystems": {
            "tenancy": [
                "app/core/lib/tenancy.rb",
                "app/core/models/concerns/business_scoped.rb",
                "app/core/models/concerns/tenant_child.rb",
                "app/core/models/business.rb"],
            "identity-access": [
                "app/models/user.rb", "app/models/token.rb",
                "app/controllers/authenticated_controller.rb",
                "app/controllers/application_controller.rb"],
            "order-shell": [
                "app/verticals/foodtruck/models/order.rb",
                "app/verticals/foodtruck/models/order_item.rb",
                "app/verticals/foodtruck/models/order_item_addon.rb",
                "app/verticals/foodtruck/models/order_event.rb",
                "app/verticals/foodtruck/services/order_service.rb", "app/verticals/foodtruck/services/order_lifecycle.rb"],
            "payments": [
                "app/verticals/foodtruck/models/payment.rb", "app/integrations/payment_gateway.rb",
                "app/integrations/mock_payment_gateway.rb"],
            "audit": [
                "app/models/audit_log.rb"],
            "reporting": [
                "app/services/daily_report.rb", "app/services/business_day.rb"],
            "soft-delete": [
                "app/core/models/concerns/soft_delete.rb",
                "app/verticals/foodtruck/models/category.rb",
                "app/verticals/foodtruck/models/customer.rb",
                "app/verticals/foodtruck/models/product.rb",
                "app/verticals/foodtruck/models/product_addon.rb",
                "app/verticals/foodtruck/models/product_addon_group.rb",
                "app/verticals/foodtruck/models/product_variant.rb"],
            "cash-ops": [
                "app/verticals/foodtruck/models/cash_register.rb",
                "app/verticals/foodtruck/models/cash_movement.rb",
                "app/verticals/foodtruck/services/cash_register_service.rb",
                "app/verticals/foodtruck/services/cash_register_ledger.rb",
                "app/verticals/foodtruck/controllers/cash_registers_controller.rb"],
            "boundary-fence": [
                "docs/CORE_CONTRACT.md", "spec/core/boundary_spec.rb",
                "config/application.rb"],
            "security-fence": [
                "spec/rls/force_flags_spec.rb",
                "spec/rls/no_superuser_operations_spec.rb",
                "spec/i18n/completeness_spec.rb",
                "docker/postgres/init-app-role.sql",
                "bin/db-demote-owner", "bin/ci"],
        },
        "gate_cmd": [
            ["docker", "compose", "--profile", "test", "run", "--rm",
             "-e", "DATABASE_URL=postgresql://app:app@db:5432/foodtruck_ops_test",
             "-e", "RAILS_ENV=test",
             "test", "bundle", "exec", "rspec"],
        ],
        "priorities_file": Path(__file__).resolve().parent / "PRIORITIES.md",
        # Tier-1 (app/core) is frozen by contract; hide it from planner menus.
        # Security fences (spec/rls, spec/i18n, postgres bootstrap) and bin/
        # are operator-owned: hidden from planning AND plan-rejected.
        "exclude_prefixes": ["app/core/", "spec/core/", "spec/rls/",
                             "spec/i18n/", "docker/postgres/", "bin/"],
        "frozen_subsystems": ["tenancy", "boundary-fence", "security-fence"],
        # Deterministic work queue when the LLM planner fails. Spec stubs are
        # pre-committed so executors extend existing files (whole-file mode).
        "fallback_tasks": [
            ["Extend spec/services/order_characterization_spec.rb with a passing "
             "characterization test of order total money math (read "
             "app/verticals/foodtruck/services/order_service.rb first to learn the real API). "
             "MUST start with require \"rails_helper\" and wrap all queries in "
             "Tenancy.with_business(business). Use ONLY real model classes from the context.",
             ["spec/services/order_characterization_spec.rb",
              "app/verticals/foodtruck/services/order_service.rb", "app/verticals/foodtruck/models/order.rb",
              "app/verticals/foodtruck/models/order_item.rb", "app/verticals/foodtruck/models/product_addon.rb"]],
            ["Extend spec/services/cash_ledger_characterization_spec.rb with passing tests of "
             "register opening balance and movement effects. "
             "MUST start with require \"rails_helper\", wrap in Tenancy.with_business, "
             "use ONLY real classes/methods from the attached sources.",
             ["spec/services/cash_ledger_characterization_spec.rb",
              "app/verticals/foodtruck/services/cash_register_service.rb", "app/verticals/foodtruck/services/cash_register_ledger.rb",
              "app/verticals/foodtruck/models/cash_register.rb", "app/verticals/foodtruck/models/cash_movement.rb"]],
            ["AUDIT ONLY, no patches: check every app/verticals/foodtruck/controllers/*_controller.rb "
             "action that loads a record by params[:id] and report any missing authorize! call.",
             []],
            ["Extend spec/verticals/foodtruck/models/payment_characterization_spec.rb with passing "
             "tests of payment status transitions. "
             "MUST start with require \"rails_helper\", wrap in Tenancy.with_business.",
             ["spec/verticals/foodtruck/models/payment_characterization_spec.rb",
              "app/verticals/foodtruck/models/payment.rb"]],
            ["AUDIT ONLY, no patches: sweep vertical controllers for strong-param permit lists "
             "exposing business_id, user_id or money-object status fields; report file+line.",
             []],
            ["Extend spec/verticals/foodtruck/models/order_event_characterization_spec.rb with "
             "passing tests of the event trail written on order creation/status change. "
             "MUST start with require \"rails_helper\", wrap in Tenancy.with_business.",
             ["spec/verticals/foodtruck/models/order_event_characterization_spec.rb",
              "app/verticals/foodtruck/models/order_event.rb", "app/verticals/foodtruck/models/order.rb"]],
            ["AUDIT ONLY, no patches: search vertical models for .unscoped, unscoped find_by(id:) "
             "in class methods, and raw SQL; report each hit with context.",
             []],
            ["Extend spec/models/business_scoped_characterization_spec.rb with passing tests that "
             "BusinessScoped adds a business_id default scope and Current.business_id! raises unset. "
             "MUST start with require \"rails_helper\".",
             ["spec/models/business_scoped_characterization_spec.rb",
              "app/core/models/concerns/business_scoped.rb", "app/core/models/current.rb"]],
        ],
    },
}

# Active profile globals — set by load_profile()
ACTIVE_SURFACE = []
ACTIVE_SURFACE_BY_NAME = {}
ACTIVE_GATE_CMD = []
ACTIVE_PRIORITIES_FILE = None
ACTIVE_EXCLUDE_PREFIXES = []
ACTIVE_FALLBACK_TASKS = []
ACTIVE_FROZEN_SUBSYSTEMS = ()


def load_profile(repo_path):
    """Resolve the project profile for *repo_path*.

    Returns the profile dict.  Falls back to the garage-ops profile when no
    exact match is found, logging a warning.
    """
    global ACTIVE_SURFACE, ACTIVE_SURFACE_BY_NAME, ACTIVE_GATE_CMD, ACTIVE_PRIORITIES_FILE
    global ACTIVE_EXCLUDE_PREFIXES, ACTIVE_FALLBACK_TASKS, ACTIVE_FROZEN_SUBSYSTEMS
    real = os.path.realpath(str(repo_path))
    profile = PROFILES.get(real)
    if profile is None:
        fallback_key = "/home/pedrp/Área de trabalho/Traycer Workspace/garage-ops"
        profile = PROFILES[fallback_key]
        log(f"no profile for {real}, using default (garage-ops)")
    subs = profile["subsystems"]
    ACTIVE_SURFACE = [{"name": n, "files": f} for n, f in subs.items()]
    ACTIVE_SURFACE_BY_NAME = {s["name"]: s for s in ACTIVE_SURFACE}
    ACTIVE_GATE_CMD = profile["gate_cmd"]
    ACTIVE_PRIORITIES_FILE = profile.get("priorities_file")
    ACTIVE_EXCLUDE_PREFIXES = tuple(profile.get("exclude_prefixes", []))
    ACTIVE_FALLBACK_TASKS = [tuple(t) for t in profile.get("fallback_tasks", [])]
    ACTIVE_FROZEN_SUBSYSTEMS = tuple(profile.get("frozen_subsystems", []))
    return profile


SURFACE = [
    {"name": "order-lifecycle",
     "files": ["app/services/order_lifecycle.rb", "app/services/order_service.rb",
               "app/models/order.rb", "app/models/order_event.rb"]},
    {"name": "cart-checkout",
     "files": ["app/services/order_cart.rb", "app/models/order_item.rb",
               "app/models/order_item_addon.rb"]},
    {"name": "menu-catalog",
     "files": ["app/services/menu_query.rb", "app/models/category.rb",
               "app/models/product.rb", "app/models/product_variant.rb",
               "app/models/product_addon.rb", "app/models/product_addon_group.rb"]},
    {"name": "cash-register",
     "files": ["app/services/cash_register_service.rb", "app/services/cash_register_ledger.rb",
               "app/services/business_day.rb", "app/models/cash_register.rb",
               "app/models/cash_movement.rb"]},
    {"name": "payments",
     "files": ["app/models/payment.rb", "app/integrations/payment_gateway.rb",
               "app/integrations/mock_payment_gateway.rb"]},
    {"name": "daily-reports",
     "files": ["app/services/daily_report.rb"]},
    {"name": "integrations",
     "files": ["app/models/integration_setting.rb", "app/integrations/fiscal_provider.rb",
               "app/integrations/maps_provider.rb", "app/integrations/marketplace_provider.rb",
               "app/integrations/messaging_provider.rb"]},
    {"name": "tenancy-rls",
     "files": ["lib/tenancy.rb", "app/models/concerns/business_scoped.rb",
               "app/models/concerns/tenant_child.rb", "app/models/business.rb"]},
    {"name": "auth-users",
     "files": ["app/models/user.rb", "app/models/token.rb", "app/models/current.rb",
               "app/controllers/authenticated_controller.rb"]},
    {"name": "customers-delivery",
     "files": ["app/models/customer.rb", "app/services/customer_history.rb",
               "app/models/delivery.rb", "app/models/delivery_address.rb"]},
    {"name": "audit-log",
     "files": ["app/models/audit_log.rb"]},
    {"name": "web-surface",
     "files": ["app/controllers/orders_controller.rb", "app/controllers/cash_registers_controller.rb",
               "app/controllers/menu_controller.rb", "app/controllers/kitchen_controller.rb",
               "app/controllers/pos_controller.rb", "app/controllers/daily_reports_controller.rb"]},
]


# ----------------------------------------------------------------------
# ROLE RESOLUTION (elastic: roles follow machine availability)
# ----------------------------------------------------------------------

LAST_RESOLVE_STATE = {}

# role -> (model, url) of the last candidate that produced usable output.
# Checked first so a weak primary doesn't re-cost us its failure latency on
# every iteration; cleared implicitly when the machine drops off the list.
STICKY_CANDIDATES = {}

BACKEND_URLS = {
    "mi50": "http://127.0.0.1:1234",
    "rx6600": "http://192.168.0.245:1234",
    "rtx5050": "http://192.168.0.85:1234",
}

# Preference order per role, strongest-first for heavy roles. The reviewer
# prefers a DIFFERENT machine than the executor so both never fight over the
# same VRAM when two machines are online. With one machine online it serves
# every role; if a machine drops, the survivors pick up its roles on the
# next iteration.
DEFAULT_PREFS = {
    "EXECUTOR": ["mi50", "rtx5050", "rx6600"],
    # Light roles ride the fastest available secondary; the spare takes them
    # only when it's gone. Sequential phases mean planner/reviewer never
    # contend for the same slot.
    "PLANNER": ["rtx5050", "rx6600", "mi50"],
    "REVIEWER": ["rtx5050", "rx6600", "mi50"],
}


def role_prefs(role):
    """Preference list for a role; <ROLE>_BACKEND overrides (comma-separated)."""
    env = os.environ.get(f"{role}_BACKEND")
    if env:
        keys = [k.strip() for k in env.split(",") if k.strip()]
        if keys:
            return keys
    return DEFAULT_PREFS[role]


async def machine_models(client, base_url):
    """([loaded_llm_keys], first_downloaded_llm_key) on an LM Studio server,
    or None if the machine is unreachable."""
    try:
        r = await client.get(f"{base_url}/api/v1/models", timeout=5)
        r.raise_for_status()
        loaded, available = [], None
        for m in r.json().get("models", []):
            if m.get("type", "llm") != "llm":
                continue
            key = m.get("key")
            if not key:
                continue
            if m.get("loaded_instances"):
                loaded.append(key)
            available = available or key
        return loaded, available
    except Exception:
        return None


# When a machine has several models loaded, roles pick by hint order:
# executor wants the biggest brain available, light roles the fastest.
ROLE_MODEL_HINTS = {
    "EXECUTOR": ("14b", "9b", "12b", "2b"),
    "PLANNER": ("2b", "9b", "12b", "14b"),
    "REVIEWER": ("2b", "9b", "12b", "14b"),
}


def pick_model(loaded, role):
    """Best loaded model for a role given its hint order, else first loaded."""
    hints = ROLE_MODEL_HINTS.get(role, ())
    for h in hints:
        for k in loaded:
            if h in k.lower():
                return k
    return loaded[0] if loaded else None


async def resolve_roles(client):
    """Elastically bind every role to an online machine.

    Returns ({ROLE: (model, url)}, [problems]). Explicit <ROLE>_MODEL wins
    over everything and routes through the router. Otherwise each role walks
    its preference list and binds to the first reachable machine with an LLM
    (currently-loaded models preferred, best match by ROLE_MODEL_HINTS;
    otherwise the first downloaded one, which LM Studio JIT-loads on demand).
    """
    global LAST_RESOLVE_STATE
    resolved, problems = {}, []
    state = {}
    for key, base in BACKEND_URLS.items():
        state[key] = await machine_models(client, base)
    LAST_RESOLVE_STATE = state

    for role in ("EXECUTOR", "REVIEWER", "PLANNER"):
        explicit = os.environ.get(f"{role}_MODEL")
        if explicit:
            resolved[role] = (explicit, ROUTER_URL)
            continue
        for key in role_prefs(role):
            base = BACKEND_URLS.get(key)
            if not base:
                problems.append(f"{role}: unknown backend '{key}' "
                                f"(known: {', '.join(sorted(BACKEND_URLS))})")
                continue
            ms = state.get(key)
            if not ms:
                continue  # machine unreachable — try next preference
            model = pick_model(ms[0], role) or ms[1]
            if model:
                resolved[role] = (model, f"{base}/v1/chat/completions")
                break
        else:
            offline = [k for k, v in state.items() if not v]
            problems.append(f"{role}: no online machine from "
                            f"[{', '.join(role_prefs(role))}]"
                            + (f" (offline: {', '.join(offline)})" if offline else ""))
    return resolved, problems


def bind_roles(resolved):
    """Rebind the module-level role globals from a resolve_roles() result."""
    global PLANNER_MODEL, EXECUTOR_MODEL, REVIEWER_MODEL
    global PLANNER_URL, EXECUTOR_URL, REVIEWER_URL
    if "PLANNER" in resolved:
        PLANNER_MODEL, PLANNER_URL = resolved["PLANNER"]
    if "EXECUTOR" in resolved:
        EXECUTOR_MODEL, EXECUTOR_URL = resolved["EXECUTOR"]
    if "REVIEWER" in resolved:
        REVIEWER_MODEL, REVIEWER_URL = resolved["REVIEWER"]


def role_candidates(role):
    """Ordered [(model, url)] across this role's preferred online machines.

    Used for escalation: a role that keeps failing on its primary machine can
    retry on the next preference (e.g. planner gives up on a small fast model
    and escalates to the big one) without waiting for the next rebind.
    """
    out = []
    seen = set()
    explicit = os.environ.get(f"{role}_MODEL")
    if explicit:
        return [(explicit, ROUTER_URL)]
    for key in role_prefs(role):
        base = BACKEND_URLS.get(key)
        if not base or base in seen:
            continue
        ms = LAST_RESOLVE_STATE.get(key)
        if not ms:
            continue  # machine unreachable at last probe
        model = pick_model(ms[0], role) or ms[1]
        if model:
            seen.add(base)
            out.append((model, f"{base}/v1/chat/completions"))
    sticky = STICKY_CANDIDATES.get(role)
    if sticky and sticky in out:
        out.remove(sticky)
        out.insert(0, sticky)
    return out


def roles_changed(resolved):
    """True if any role's (model, url) differs from the current binding."""
    current = {"PLANNER": (PLANNER_MODEL, PLANNER_URL),
               "EXECUTOR": (EXECUTOR_MODEL, EXECUTOR_URL),
               "REVIEWER": (REVIEWER_MODEL, REVIEWER_URL)}
    return any(resolved[k] != current[k] for k in resolved)


# ----------------------------------------------------------------------
# LOGGING
# ----------------------------------------------------------------------

def log(msg):
    line = time.strftime("%Y-%m-%d %H:%M:%S") + " " + msg
    print(line, flush=True)
    with open(ACTIVITY_F, "a") as f:
        f.write(line + "\n")


# ----------------------------------------------------------------------
# SUBPROCESS (sync — file/git/docker operations)
# ----------------------------------------------------------------------

def run(cmd, timeout=900):
    try:
        p = subprocess.run(cmd, cwd=str(REPO), capture_output=True, text=True,
                           timeout=timeout, shell=isinstance(cmd, str))
        return p.returncode, (p.stdout + p.stderr).strip()
    except subprocess.TimeoutExpired:
        return 124, "timeout"


# ----------------------------------------------------------------------
# LLM CALLS (async — routed through Hermes on localhost:8000)
# ----------------------------------------------------------------------

async def chat(client, model, prompt, max_tokens=1200, temperature=0.3, tries=4,
               params=None, with_reasoning=False, system=None, url=None):
    msgs = []
    if system:
        msgs.append({"role": "system", "content": system})
    msgs.append({"role": "user", "content": prompt})
    body = {"model": model,
            "messages": msgs,
            "max_tokens": max_tokens, "temperature": temperature}
    if params:
        body.update(params)
    headers = {"Authorization": f"Bearer {LOOP_API_KEY}"} if LOOP_API_KEY else {}
    for i in range(tries):
        try:
            r = await client.post(url or ROUTER_URL, json=body, headers=headers, timeout=7200)
            r.raise_for_status()
            resp = r.json()
            msg = resp["choices"][0]["message"]
            content = msg.get("content") or ""
            finish = resp["choices"][0].get("finish_reason") or ""
            reasoning = msg.get("reasoning_content") or ""
            if not content and reasoning:
                content = reasoning
            if with_reasoning:
                return content, reasoning, finish
            return content
        except Exception as e:
            log(f"chat retry {i+1}/{tries} ({type(e).__name__}: {e})")
            await asyncio.sleep(10 * (i + 1))
    return (None, None, None) if with_reasoning else None


# ----------------------------------------------------------------------
# GIT HELPERS (sync)
# ----------------------------------------------------------------------

def git_head():
    rc, out = run(["git", "rev-parse", "--short", "HEAD"])
    return out if rc == 0 else "?"


def git_status_count():
    rc, out = run(["git", "status", "--porcelain"])
    if rc != 0:
        return "?"
    return str(len([l for l in out.splitlines() if l.strip()]))


# ----------------------------------------------------------------------
# STATE
# ----------------------------------------------------------------------

def state_load():
    d = {"iteration": 0, "history": [], "consecutive_failures": 0, "forced_audit": False, "surface": {}}
    if STATE_F.exists():
        try:
            loaded = json.loads(STATE_F.read_text())
            if isinstance(loaded, dict):
                d.update(loaded)
        except Exception:
            pass
    d.setdefault("surface", {})
    d.setdefault("consecutive_failures", 0)
    d.setdefault("forced_audit", False)
    d.setdefault("history", [])
    return d


def state_save(st):
    STATE_F.write_text(json.dumps(st, indent=2))


# ----------------------------------------------------------------------
# PLANNER
# ----------------------------------------------------------------------

def list_repo_files():
    """List key app/ and spec/ files so the planner suggests real paths.

    Files under the profile's exclude_prefixes are hidden (e.g. frozen
    app/core/ after Tier-1) so the planner can't propose touching them.
    """
    def visible(paths):
        return [p for p in paths if not any(str(p).startswith(x) for x in ACTIVE_EXCLUDE_PREFIXES)]
    try:
        rc, out = run(["find", str(REPO / "app"), "-name", "*.rb", "-type", "f"], timeout=10)
        app_files = sorted(Path(p).relative_to(REPO) for p in out.splitlines() if p.strip()) if rc == 0 else []
        rc, out = run(["find", str(REPO / "spec"), "-name", "*_spec.rb", "-type", "f"], timeout=10)
        spec_files = sorted(Path(p).relative_to(REPO) for p in out.splitlines() if p.strip()) if rc == 0 else []
        return visible(app_files)[:80], visible(spec_files)[:30]
    except Exception:
        return [], []


def priority_directives():
    """Optional operator steering: PRIORITIES.md from the active profile.

    When present, its content is injected into the planner prompt and takes
    precedence over the default surface-driven preferences. Delete or empty
    the file to return to fully autonomous planning.
    """
    p = ACTIVE_PRIORITIES_FILE or (Path(__file__).resolve().parent / "PRIORITIES.md")
    try:
        txt = p.read_text(encoding="utf-8").strip()
        return txt if txt else ""
    except Exception:
        return ""


def planner_prompt(st, head, dirty):
    hist = st.get("history", [])[-5:]
    hist_txt = "\n".join(f"- {h['iteration']}: {h['mode']} -> {h['outcome'][:80]}" for h in hist) or "- (none)"
    forced = "Forced mode: audit (read-only) because recent iterations failed or were risky." if st.get("forced_audit") else ""
    app_files, spec_files = list_repo_files()
    file_list = "\n".join(f"  {f}" for f in app_files)
    spec_list = "\n".join(f"  {f}" for f in spec_files)
    directives = priority_directives()
    directives_txt = ""
    if directives:
        directives_txt = f"""
PRIORITY DIRECTIVES (operator-issued, from PRIORITIES.md) — these OVERRIDE the
preferences below. Work through them IN ORDER, one per iteration. A directive
is complete only when its acceptance criteria hold AND the full gate passes.
When all directives are done, say so by returning to the default preferences.
--- DIRECTIVES START ---
{directives}
--- DIRECTIVES END ---
"""
    return f"""You are the planner in an autonomous loop on a Rails 8 POS app (foodtruck-ops), repo at {REPO}.
Current state: HEAD={head}, dirty_files={dirty}, iteration={st['iteration']}.
Recent iterations:
{hist_txt}
{forced}
Required subsystems still needing coverage (prefer auditing pending/audited ones, patching issues):
{surface_summary(st)}
EXISTING APP FILES (only suggest these or new files in same directories):
{file_list}
EXISTING SPEC FILES:
{spec_list}
CRITICAL: The "files" array MUST contain paths that exist in the lists above. Do NOT invent file names. For new features, suggest creating files in the same directory pattern (e.g. app/models/new_thing.rb).
{directives_txt}
GOAL: Implement at least 1 concrete feature or fix every 2 hours. Prefer patch mode — audit only when you need to understand unfamiliar code first, then immediately follow up with a patch. Do NOT audit the same subsystem twice without patching in between.
Modes available:
- audit: read-only analysis of a small slice of code (services, specs, migrations, RLS) -> findings only. Use sparingly.
- patch: a SMALL safe fix or NEW feature (app/ or spec/ files only, no Gemfile/migrations/structure.sql/config). Add specs. Will be gated by rubocop + full rspec; must pass or it reverts. PREFER THIS MODE.
- demo: improvements to bin/demo-data.rb demo seed (catalog, cash register, gateway settings). Gated by runner + /up.
- watch: regression/drift checks (structure.sql vs migrations, redis pin, coverage) -> findings only.
Rules: if forced_audit is set, pick audit. If previous iteration failed, prefer audit or watch (non-destructive). Keep tasks SMALL and verifiable. PREFER patch mode — it produces real code changes. Audit is only a stepping stone to patching.
Respond with ONLY a JSON object, no markdown, no commentary:
{{"mode": "audit|patch|demo|watch", "task": "one concise sentence describing what the executor should produce", "files": ["relative/path1", ...]}}"""


def parse_planner(raw):
    if not raw:
        return None
    s = raw.find("{")
    e = raw.rfind("}")
    if s < 0 or e < 0:
        return None
    try:
        d = json.loads(raw[s:e + 1])
    except Exception:
        return None
    if d.get("mode") not in ("audit", "patch", "demo", "watch"):
        return None
    return {"mode": d["mode"],
            "task": str(d.get("task", "")),
            "files": [str(f) for f in (d.get("files") or [])][:6]}


# ----------------------------------------------------------------------
# SURFACE TRACKING
# ----------------------------------------------------------------------

def subsystem_for(files):
    for s in ACTIVE_SURFACE:
        if any(f in s["files"] for f in files):
            return s["name"]
    return None


def surface_next(st):
    surf = st.get("surface", {})
    for s in ACTIVE_SURFACE:
        rec = surf.get(s["name"], {})
        if rec.get("status") == "issues" and rec.get("patch_attempts", 0) < 3:
            return "patch", s
    for s in ACTIVE_SURFACE:
        if surf.get(s["name"], {}).get("status") in (None, "pending", "audited"):
            return "audit", s
    for s in ACTIVE_SURFACE:
        if surf.get(s["name"], {}).get("status") == "issues":
            return "audit", s
    return None, None


def surface_next_pair(st):
    """Return two (mode, subsystem) tuples for RAID 0 parallel processing."""
    first_mode, first_sub = surface_next(st)
    if not first_sub:
        return []
    pair = [(first_mode, first_sub)]
    # Find the next unprocessed subsystem that isn't the first one
    surf = st.get("surface", {})
    for s in ACTIVE_SURFACE:
        if s["name"] == first_sub["name"]:
            continue
        rec = surf.get(s["name"], {})
        if rec.get("status") == "issues" and rec.get("patch_attempts", 0) < 3:
            pair.append(("patch", s))
            break
    if len(pair) < 2:
        for s in ACTIVE_SURFACE:
            if s["name"] == first_sub["name"]:
                continue
            if surf.get(s["name"], {}).get("status") in (None, "pending", "audited"):
                pair.append(("audit", s))
                break
    if len(pair) < 2:
        for s in ACTIVE_SURFACE:
            if s["name"] == first_sub["name"]:
                continue
            if surf.get(s["name"], {}).get("status") == "issues":
                pair.append(("audit", s))
                break
    return pair


def surface_done(st):
    surf = st.get("surface", {})
    return all(surf.get(s["name"], {}).get("status") in ("clean", "documented") for s in ACTIVE_SURFACE)


def surface_counts(st):
    surf = st.get("surface", {})
    done = sum(1 for s in ACTIVE_SURFACE if surf.get(s["name"], {}).get("status") in ("clean", "documented"))
    issues = sum(1 for s in ACTIVE_SURFACE if surf.get(s["name"], {}).get("status") == "issues")
    return done, issues


def surface_summary(st):
    surf = st.get("surface", {})
    lines = []
    for s in ACTIVE_SURFACE:
        rec = surf.get(s["name"], {})
        stt = rec.get("status", "pending")
        extra = f" (clean_audits={rec.get('clean_count', 0)})" if rec.get("clean_count") else ""
        lines.append(f"- {s['name']}: {stt}{extra}")
    return "\n".join(lines)


def mark_surface(st, name, kind):
    if not name:
        return
    if name in ACTIVE_FROZEN_SUBSYSTEMS:
        rec = st.setdefault("surface", {}).setdefault(name, {"status": "clean", "clean_count": 2})
        rec["status"] = "clean"
        return
    rec = st.setdefault("surface", {}).setdefault(
        name, {"status": "pending", "clean_count": 0, "issues_count": 0, "patch_attempts": 0})
    if kind == "clean":
        rec["clean_count"] = rec.get("clean_count", 0) + 1
        rec["status"] = "clean" if rec["clean_count"] >= 2 else "audited"
    elif kind == "issues":
        rec["issues_count"] = rec.get("issues_count", 0) + 1
        if rec.get("issues_count", 0) >= 3:
            log(f"subsystem {name} documented after {rec['issues_count']} audits found issues - best-effort patches exhausted")
            rec["status"] = "documented"
        else:
            rec["status"] = "issues"
    elif kind in ("patched", "patchfail"):
        rec["patch_attempts"] = rec.get("patch_attempts", 0) + 1
        if kind == "patched" and rec.get("status") == "issues":
            rec["status"] = "audited"
            rec["clean_count"] = 0


# ----------------------------------------------------------------------
# TASK GENERATORS
# ----------------------------------------------------------------------

def audit_task(s):
    return (f"Audit subsystem '{s['name']}' — files: {', '.join(s['files'])}. "
            "Look for bugs, RLS/tenancy violations, illegal state transitions, N+1 queries, "
            "and missing coverage. Report concrete findings between FINDINGS_START and FINDINGS_END. "
            "If nothing is wrong, write 'no issues found' between the markers.",
            s["files"][:3])


def patch_task(s, st=None):
    rec = (st or {}).get("surface", {}).get(s["name"], {})
    findings = rec.get("last_findings") or ""
    fpart = f"\nPreviously reported issues (from the last audit of this subsystem):\n{findings[:3000]}" if findings else ""
    return (f"Fix the previously reported issues in subsystem '{s['name']}'. "
            f"TARGET FILE is {s['files'][0]}.{fpart}\n"
            "Apply one minimal safe fix (optionally add a focused spec). Output ONLY a minimal unified diff "
            "between DIFF_START and DIFF_END.",
            s["files"][:1])


def gather_context(files, max_chars=EXECUTOR_FEED_CHARS, file_chars=EXECUTOR_FILE_CHARS):
    out = []
    for rel in files:
        p = REPO / rel
        if p.exists() and p.is_file():
            try:
                txt = p.read_text(errors="replace")[:file_chars]
            except Exception:
                continue
            out.append(f"--- FILE: {rel} ---\n{txt}")
    return "\n".join(out)[:max_chars]


def executor_prompt(mode, task, context, head, iteration, target=None, target_lines=0):
    # For large files, only diff mode is practical (FILE would exceed token limits)
    use_file_mode = target_lines > 0 and target_lines <= 300
    mode_instr = {
        "audit": "Analyze the files/context and produce FINDINGS as a concise bullet list of concrete issues "
                 "(bugs, RLS/tenancy violations, N+1, missing coverage, edge cases). If nothing is wrong, say so. "
                 "Do NOT propose code changes to apply. Wrap output between FINDINGS_START and FINDINGS_END.",
        "watch": "Check the given repo facts for drift/regressions and produce FINDINGS between FINDINGS_START and "
                 "FINDINGS_END (bullets). If healthy, say 'no drift found'.",
        "patch": ("Fix a small issue OR implement a small new feature in TARGET FILE.\n"
                 "MANDATORY: Produce the COMPLETE modified file content (works for ALL file sizes).\n"
                 "  - First line: FILE_START\n"
                 "  - Last line: FILE_END\n"
                 "  - Between them: the ENTIRE file content with your changes applied\n"
                 "  - Do NOT truncate or abbreviate — include every line of the file\n"
                 "  - The system auto-generates the git diff from your complete file output\n\n"
                 "If you cannot produce a safe change, reply: FILE_START\nNO_FIX\nFILE_END\n"
                 "CRITICAL: Raw diffs (DIFF_START/DIFF_END) are rejected because context lines don't match.\n"
                 "Always use FILE_START/FILE_END with the complete modified file.\n\n"
                 "CONSTRAINTS — violating any of these will break tests:\n"
                 "1. Do NOT translate, reword, or modify any user-facing strings (error messages, labels, text).\n"
                 "   Leave ALL string literals EXACTLY as they are.\n"
                 "2. Do NOT add new validations, error checks, or guard clauses not in the original code.\n"
                 "3. Do NOT reformat, re-indent, or change whitespace on unchanged lines.\n"
                 "4. Do NOT add new method calls, includes, or associations.\n"
                 "5. Only change the specific lines related to the audit finding. If unsure, reply NO_FIX."),
        "demo": "Produce a minimal unified diff (git diff format) against bin/demo-data.rb with one small "
                "improvement (e.g. an extra product or category). The FIRST line of your reply must be "
                "DIFF_START, the LAST line DIFF_END, and between them ONLY the diff. Do not analyze or "
                "repeat the diff.",
    }[mode]
    target_line = f"\nTARGET FILE: {target}\n" if target else ""
    return f"""You are the executor in an autonomous loop on the Rails 8 POS app at {REPO} (HEAD={head}, iteration {iteration}).
Task from planner: {task}
{target_line}
Context:
{context or "(no file context provided)"}
{mode_instr}"""


# ----------------------------------------------------------------------
# DIFF EXTRACTION / NORMALIZATION
# ----------------------------------------------------------------------

def extract_block(raw, start, end):
    if not raw:
        return None
    m = re.search(re.escape(start) + r"(.*?)" + re.escape(end), raw, re.S)
    return m.group(1).strip() if m else None


def repair_hunk_counts(c):
    lines = c.split("\n")
    out = []
    i = 0
    while i < len(lines):
        ln = lines[i]
        if ln.startswith("@@ -"):
            old = new = 0
            j = i + 1
            while j < len(lines):
                b = lines[j]
                if b.startswith(("@@ ", "--- ", "+++ ", "diff --git")):
                    break
                if b.startswith((" ", "-")) and not b.startswith("\\"):
                    old += 1
                if b.startswith((" ", "+")):
                    new += 1
                j += 1
            m = re.match(r"^(@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@)(.*)$", ln)
            if m:
                out.append("@@ -%s%s +%s%s @@%s" % (
                    m.group(2), (",%d" % old) if old != 1 else "",
                    m.group(4), (",%d" % new) if new != 1 else "",
                    m.group(6)))
            else:
                out.append(ln)
            out.extend(lines[i + 1:j])
            i = j
            continue
        out.append(ln)
        i += 1
    return "\n".join(out)


def normalize_diff(c):
    c = (c or "").replace("\r", "")
    lines = c.split("\n")
    body = []
    for ln in lines[:-1]:
        body.append(" " if ln == "" else ln)
    if lines:
        body.append(lines[-1])
    out = "\n".join(body)
    # Fix common model mistakes in diff headers
    fixed = []
    for ln in out.split("\n"):
        # Strip trailing diffstat (e.g. " | 1 +")
        if re.match(r"^(---|\+\+\+) \S+ \| \d+", ln):
            ln = ln.split(" | ")[0]
        # Add missing a/b/ prefixes (skip if already present)
        if re.match(r"^--- [^/]", ln) and not ln.startswith("--- /dev/null") and not ln.startswith("--- a/"):
            ln = "--- a/" + ln[len("--- "):]
        if re.match(r"^\+\+\+ [^/]", ln) and not ln.startswith("+++ /dev/null") and not ln.startswith("+++ b/"):
            ln = "+++ b/" + ln[len("+++ "):]
        fixed.append(ln)
    out = "\n".join(fixed)
    if not out.endswith("\n"):
        out += "\n"
    out = repair_hunk_counts(out)
    return fix_hunk_positions(out)


def fix_hunk_positions(diff_text):
    """Correct hunk line numbers by matching context lines against actual file content.

    Models often produce wrong @@ -old_start @@ numbers. This function finds the
    correct position by searching for the context lines in the actual file.
    """
    if not diff_text:
        return diff_text

    # Extract file path from diff headers
    m = re.search(r"^\+\+\+ b/(.+)$", diff_text, re.M)
    if not m:
        return diff_text
    rel_path = m.group(1).strip()
    file_path = REPO / rel_path
    if not file_path.exists():
        return diff_text

    try:
        file_lines = file_path.read_text(errors="replace").splitlines()
    except Exception:
        return diff_text

    lines = diff_text.split("\n")
    out = []
    i = 0
    while i < len(lines):
        ln = lines[i]
        m = re.match(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(.*)$", ln)
        if m:
            old_start = int(m.group(1))
            old_count = int(m.group(2)) if m.group(2) is not None else None
            new_start = int(m.group(3))
            new_count = int(m.group(4)) if m.group(4) is not None else None
            hunk_header_suffix = m.group(5) or ""

            # Collect hunk lines
            j = i + 1
            hunk_lines = []
            while j < len(lines):
                hl = lines[j]
                if hl.startswith("@@ ") or hl.startswith("--- ") or hl.startswith("+++ ") or hl.startswith("diff --git"):
                    break
                hunk_lines.append(hl)
                j += 1

            # Extract context lines (lines starting with space) from the hunk
            context_lines = [hl[1:] for hl in hunk_lines if hl.startswith(" ")]

            if context_lines:
                # Search for the first context line in the file
                first_ctx = context_lines[0]
                best_pos = None
                # Try to find where these context lines appear in the file
                for idx in range(len(file_lines)):
                    if file_lines[idx].rstrip() == first_ctx.rstrip():
                        # Check if all context lines match
                        match = True
                        for ci, ctx in enumerate(context_lines):
                            fi = idx + ci
                            if fi >= len(file_lines) or file_lines[fi].rstrip() != ctx.rstrip():
                                match = False
                                break
                        if match:
                            best_pos = idx + 1  # 1-indexed
                            break

                if best_pos is not None and best_pos != old_start:
                    # Recalculate old_count from actual context + removed lines
                    actual_old = sum(1 for hl in hunk_lines if hl.startswith(" ") or hl.startswith("-"))
                    actual_new = sum(1 for hl in hunk_lines if hl.startswith(" ") or hl.startswith("+"))
                    out.append(f"@@ -{best_pos},{actual_old} +{best_pos},{actual_new} @@{hunk_header_suffix}")
                else:
                    out.append(ln)
            else:
                out.append(ln)

            out.extend(hunk_lines)
            i = j
            continue
        out.append(ln)
        i += 1
    return "\n".join(out)


def extract_diff(raw):
    # Executor escape hatch: FILE_START\nNO_FIX\nFILE_END is a polite
    # refusal, not file content. Surface it as "no diff produced".
    if extract_block(raw or "", "FILE_START", "FILE_END") and \
            extract_block(raw, "FILE_START", "FILE_END").strip() == "NO_FIX":
        return None, False
    if not raw:
        return None, False
    # Prefer FILE_START/FILE_END (complete file) over raw diffs.
    # Raw diffs generated by LLMs almost always have wrong context lines,
    # causing git apply to fail. With the complete file we compute an
    # accurate diff via unified_diff_text().
    whole = extract_block(raw, "FILE_START", "FILE_END")
    if whole:
        return whole, True
    fences = re.findall(r"```diff\s*\n(.*?)```", raw, re.S)
    blocks = re.findall(re.escape("DIFF_START") + r"(.*?)" + re.escape("DIFF_END"), raw, re.S)
    candidates = list(fences) + list(blocks)
    if not blocks and "DIFF_START" in raw:
        tail = raw[raw.rfind("DIFF_START") + len("DIFF_START"):]
        candidates.append(tail)
    for c in reversed(candidates):
        c = c.strip()
        if not c:
            continue
        has_headers = "\n--- a/" in c or c.startswith("--- a/")
        has_hunks = re.search(r"^@@ -\d+", c, re.M)
        if not has_headers and not has_hunks:
            continue
        if has_headers:
            idx = c.rfind("\n--- a/")
            if idx >= 0:
                c = c[idx + 1:]
            elif c.startswith("diff --git") and "--- a/" in c:
                c = c[c.find("\n--- a/"):]
        if re.search(r"^@@ -\d+", c, re.M):
            if len(c) > 10:
                return normalize_diff(c), False
    return None, False


def unified_diff_text(path, old, new):
    diff = difflib.unified_diff(old.splitlines(keepends=True),
                                new.splitlines(keepends=True),
                                fromfile=f"a/{path}", tofile=f"b/{path}", n=3)
    text = f"diff --git a/{path} b/{path}\n" + "".join(diff)
    if not text.endswith("\n"):
        text += "\n"
    return text


# ----------------------------------------------------------------------
# FINDINGS
# ----------------------------------------------------------------------

def append_findings(mode, task, content, head, iteration):
    FINDINGS_F.parent.mkdir(parents=True, exist_ok=True)
    block = f"""\n## Iteration {iteration} [{mode}] HEAD={head}
task: {task}
{content}"""
    existing = ""
    if FINDINGS_F.exists():
        existing = FINDINGS_F.read_text()
    lines = (existing + block).splitlines()
    if len(lines) > 400:
        lines = lines[-400:]
    FINDINGS_F.write_text("\n".join(lines) + "\n")


# ----------------------------------------------------------------------
# GIT GATE (branch, apply, rubocop, rspec, merge)
# ----------------------------------------------------------------------

def parse_diff_paths(diff):
    paths = re.findall(r"^diff --git a/(\S+) b/\S+", diff, re.M)
    if not paths:
        paths = re.findall(r"^--- a/(\S+)", diff, re.M)
    return [p.removeprefix("a/") for p in paths]


def rollback_branch(n, paths):
    run(["git", "checkout", "-f", "main"])
    run(["git", "branch", "-D", f"loop/patch-{n}"])
    for p in paths:
        run(["git", "clean", "-fd", "--", p])


def gate_apply(mode, diff, n, gate_cmd=None):
    paths = parse_diff_paths(diff)
    if not paths:
        return False, "no file paths in diff"
    if mode == "demo":
        if paths != ["bin/demo-data.rb"]:
            return False, f"demo diff must touch only bin/demo-data.rb (got {paths})"
        allowed = ["bin/demo-data.rb"]
    else:
        allowed = paths
    for p in allowed:
        if any(p.startswith(f) for f in FORBIDDEN) or not any(p.startswith(a) for a in ALLOWED):
            return False, f"forbidden path: {p}"
    rc, out = run(["git", "status", "--porcelain"])
    if rc != 0 or out.strip():
        return False, f"main working tree not clean: {out[:120]}"
    if run(["git", "rev-parse", "--verify", f"loop/patch-{n}"])[0] == 0:
        run(["git", "branch", "-D", f"loop/patch-{n}"])
    rc = run(["git", "checkout", "-b", f"loop/patch-{n}"])[0]
    if rc != 0:
        return False, "could not create branch"
    diff_path = ROOT / f"patch-{n}.diff"
    if not diff.endswith("\n"):
        diff += "\n"
    diff_path.write_text(diff)
    rc, out = run(["git", "apply", "--check", str(diff_path)])
    if rc != 0:
        rollback_branch(n, paths)
        return False, f"git apply --check failed: {out[:200]}"
    rc, out = run(["git", "apply", str(diff_path)])
    if rc != 0:
        rollback_branch(n, paths)
        return False, f"git apply failed: {out[:200]}"
    # Fast syntax gate: a Ruby file that no longer parses can never pass the
    # suite — fail in seconds instead of after minutes of rspec boot. Ruby
    # lives in the dev web container (repo bind-mounted at /rails).
    for p in paths:
        if p.endswith(".rb") and (REPO / p).is_file():
            rc, out = run(["docker", "compose", "exec", "-T", "web",
                           "ruby", "-c", f"/rails/{p}"], timeout=60)
            if "Syntax OK" in out:
                continue
            lowered = (out or "").lower()
            if "syntax error" in lowered or "unexpected" in lowered:
                rollback_branch(n, paths)
                lines = (out or "").strip().splitlines()
                return False, f"syntax error in {p}: {lines[-1][:160] if lines else 'unknown'}"
            # Container unreachable / docker down: skip the fast gate and let
            # the full rspec suite decide.
    if mode == "demo":
        rc, out = run(["docker", "compose", "exec", "-T", "web",
                       "bin/rails", "runner", "bin/demo-data.rb"], timeout=600)
        if rc != 0:
            rollback_branch(n, paths)
            return False, f"demo-data runner failed: {out[:200]}"
        try:
            rc2, out2 = run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
                             "http://localhost:3000/up"], timeout=60)
            if rc2 != 0 or out2.strip() != "200":
                rollback_branch(n, paths)
                return False, f"/up not 200 after demo: {out2}"
        except Exception:
            rollback_branch(n, paths)
            return False, "/up check threw"
    else:
        cmds = gate_cmd or ACTIVE_GATE_CMD
        for cmd in cmds:
            # Append changed-file paths to rubocop for file-scoped linting
            # (matches original behavior: rubocop runs per-patch, not full codebase).
            run_cmd = cmd + allowed if "rubocop" in cmd else cmd
            rc, out = run(run_cmd, timeout=1200)
            if rc != 0:
                rollback_branch(n, paths)
                real_lines = [l for l in out.splitlines()
                              if not l.startswith("time=") and "level=warning" not in l
                              and "Container" not in l and "orphan" not in l.lower()]
                summary = "\n".join(real_lines[-20:]) if real_lines else out[-600:]
                cmd_name = cmd[-1] if cmd else "unknown"
                return False, f"{cmd_name} failed: {summary}"
    run(["git", "add", "-A"])
    run(["git", "commit", "-m",
         f"Loop {mode} {n}: auto-gated patch [model loop]"])
    run(["git", "checkout", "main"])
    rc = run(["git", "merge", "--ff-only", f"loop/patch-{n}"])[0]
    run(["git", "branch", "-D", f"loop/patch-{n}"])
    if rc != 0:
        return False, "ff merge failed"
    return True, f"committed to main ({paths})"


# ----------------------------------------------------------------------
# WATCH (drift/regression facts)
# ----------------------------------------------------------------------

def watch_facts():
    facts = []
    rc, out = run(["git", "status", "--porcelain"])
    facts.append(f"dirty_files={len([l for l in out.splitlines() if l.strip()])}")
    mig_files = sorted(p.name[:-3] for p in (REPO / "db/migrate").glob("*.rb")) if (REPO / "db/migrate").is_dir() else []
    migs = {f.split("_")[0] for f in mig_files}
    structure = (REPO / "db/structure.sql")
    sch = set(re.findall(r"'(\d+)'", structure.read_text(errors="replace"))) if structure.exists() else set()
    facts.append(f"migrations={len(migs)} structure_sql_entries={len(sch)}")
    facts.append(f"missing_from_structure={sorted(migs - sch)[:5]}")
    facts.append(f"orphan_in_structure={sorted(sch - migs)[:5]}")
    rc, out = run(["bash", "-c", "grep -n 'redis' Gemfile | head -2"])
    facts.append(f"redis_pin={'< 6' if '< 6' in out else out.strip()[:40] or 'UNKNOWN'}")
    rc, out = run(["bash", "-c", "cat coverage/.last_run.json 2>/dev/null | grep -oP '\"line\":\\s*[0-9.]+' | head -1"])
    facts.append(f"coverage={out.strip() or 'no run'}")
    rc, out = run(["bash", "-c", "grep -c '^(' db/structure.sql"])
    facts.append(f"structure_tables={out.strip()}")
    return "\n".join("- " + f for f in facts)


DEFAULT_TASKS = {
    "audit": ("Audit app/services/order_service.rb, app/integrations/*.rb and app/models/integration_setting.rb "
              "for RLS/tenancy violations, error handling, and spec coverage gaps. Findings only.",
              ["app/services/order_service.rb", "app/models/integration_setting.rb"]),
    "watch": ("Run the drift/regression checks in the context and report findings only.",
              []),
    "patch": ("Produce a minimal unified diff fixing the single most obvious lint or N+1 issue in "
              "app/services/order_service.rb (or a trivial rubocop offense). No Gemfile/migrations/config.",
              ["app/services/order_service.rb"]),
    "demo": ("Improve the bin/demo-data.rb demo seed (e.g. add a delivery-type product or a second category). "
             "Produce a unified diff to bin/demo-data.rb only.",
             ["bin/demo-data.rb"]),
}


# ----------------------------------------------------------------------
# MAIN LOOP (async)
# ----------------------------------------------------------------------

async def main(client, app_state, config):
    global REPO
    repo = config.get("repo") or str(REPO)
    REPO = Path(repo)

    profile = load_profile(REPO)
    st = state_load()
    iteration = st.get("iteration", 0) + 1
    os.makedirs(ROOT, exist_ok=True)
    log(f"loop start repo={REPO} profile_subsystems={list(profile['subsystems'].keys())}")

    resolved, problems = await resolve_roles(client)
    while "EXECUTOR" not in resolved or "PLANNER" not in resolved:
        # Machines may still be booting (e.g. loop service starts before
        # LM Studio after a reboot) — wait instead of dying and requiring
        # a manual service restart.
        for p in problems:
            log(f"role unresolvable: {p}")
        log("loop waiting for machines - retrying in 60s")
        app_state.loop_state = {"status": "waiting", "iteration": iteration,
                                "detail": ("unresolved roles: "
                                           + "; ".join(problems))[:200]}
        await asyncio.sleep(60)
        resolved, problems = await resolve_roles(client)

    bind_roles(resolved)
    log(f"roles bound: planner={PLANNER_MODEL}@{PLANNER_URL} "
        f"executor={EXECUTOR_MODEL}@{EXECUTOR_URL} "
        f"reviewer={REVIEWER_MODEL}@{REVIEWER_URL}")

    crash_streak = 0
    main.last_crash_ts = 0.0
    while True:
        try:
            await _main_loop(client, app_state, st, iteration)
            return
        except asyncio.CancelledError:
            # Caught here (not just in run_loop) so we can report the real
            # iteration reached — run_loop has no access to this local variable,
            # so its own handler previously always reported iteration=0.
            log(f"loop cancelled at iteration {iteration}")
            app_state.loop_state = {"status": "stopped", "iteration": iteration, "detail": "cancelled"}
            raise
        except Exception as e:
            # Crash containment: one bad iteration must never kill the night.
            # Log the full traceback so root causes are diagnosable post-mortem,
            # cool down, and restart the loop body. Circuit breaker: 5 crashes
            # in a row without progress means something systemic — stop loudly.
            import traceback
            import time as _time
            now = _time.time()
            if now - main.last_crash_ts > 3600:
                crash_streak = 0
            main.last_crash_ts = now
            crash_streak += 1
            log(f"loop crashed at iteration {iteration} (streak {crash_streak}): "
                f"{type(e).__name__}: {e}")
            for ln in traceback.format_exc().strip().splitlines()[-14:]:
                log(f"  | {ln}")
            app_state.loop_state = {"status": "error", "iteration": iteration, "detail": str(e)[:200]}
            if crash_streak >= 5:
                log("CRITICAL: 5 consecutive crashes - stopping for manual review")
                return
            await asyncio.sleep(60)


async def _main_loop(client, app_state, st, iteration):
    backoff_seconds = 60
    while True:
        if STOP_F.exists():
            log("stop file present - exiting")
            app_state.loop_state = {"status": "stopped", "iteration": iteration, "detail": "stop file"}
            return
        if MAX_ITER and iteration > MAX_ITER:
            log(f"reached MAX_ITERATIONS={MAX_ITER} - exiting")
            app_state.loop_state = {"status": "stopped", "iteration": iteration, "detail": "max iterations"}
            return
        if surface_done(st):
            done, _ = surface_counts(st)
            if priority_directives():
                # Operator priorities outlive the surface checklist: keep the
                # loop alive so directives keep executing after PROJECT
                # COMPLETE. Delete PRIORITIES.md to let the loop retire.
                log(f"surface complete ({done}/{len(ACTIVE_SURFACE)}) but operator "
                    f"priorities remain - continuing under directive steering")
            else:
                log(f"PROJECT COMPLETE - all {done}/{len(ACTIVE_SURFACE)} required subsystems done")
                app_state.loop_state = {"status": "complete", "iteration": iteration, "detail": f"{done}/{len(ACTIVE_SURFACE)} done"}
                return

        # Elastic roles: re-probe the machines every iteration. If one goes
        # down, its roles rebind to whoever is still online; if ALL machines
        # are unreachable, back off and keep the loop alive so it resumes
        # automatically when a machine comes back.
        resolved, problems = await resolve_roles(client)
        if "EXECUTOR" not in resolved or "PLANNER" not in resolved:
            log(f"iter {iteration} no online machine can serve required roles "
                f"- backing off {backoff_seconds}s")
            app_state.loop_state = {"status": "running", "iteration": iteration,
                                    "detail": (f"role machines offline, "
                                               f"backoff {backoff_seconds}s")}
            await asyncio.sleep(backoff_seconds)
            idx = min(BACKOFF_SCHEDULE.index(backoff_seconds) + 1, len(BACKOFF_SCHEDULE) - 1) \
                if backoff_seconds in BACKOFF_SCHEDULE else len(BACKOFF_SCHEDULE) - 1
            backoff_seconds = BACKOFF_SCHEDULE[idx]
            continue
        if roles_changed(resolved):
            bind_roles(resolved)
            log(f"iter {iteration} roles rebound: planner={PLANNER_MODEL}@{PLANNER_URL} "
                f"executor={EXECUTOR_MODEL}@{EXECUTOR_URL} "
                f"reviewer={REVIEWER_MODEL}@{REVIEWER_URL}")

        # git_head/git_status_count shell out to `git`; even though each call
        # is quick, running them inline on the event loop still stalls every
        # other request (health checks, /loop/status, forwarded chat
        # completions) for however long they take. asyncio.to_thread keeps
        # main() cooperative with the rest of the server.
        head = await asyncio.to_thread(git_head)
        fmode, fs = surface_next(st)
        mode, task, files, target_sub = None, None, [], None
        praw = None

        if st.get("forced_audit"):
            s = fs if (fs and fmode == "audit") else next(
                (x for x in ACTIVE_SURFACE if st.get("surface", {}).get(x["name"], {}).get("status")
                 not in ("clean", "documented")), ACTIVE_SURFACE[0])
            mode, target_sub = "audit", s["name"]
            task, files = audit_task(s)
            st["forced_audit"] = False
        else:
            # Planner escalation: walk the role's candidate machines in
            # preference order (fast small model first, big model as the
            # escalator). A weak model that keeps emitting unparseable plans
            # hands over to the next candidate instead of degrading the whole
            # iteration to the deterministic fallback.
            prompt = planner_prompt(st, head, await asyncio.to_thread(git_status_count))
            candidates = role_candidates("PLANNER") or [(PLANNER_MODEL, PLANNER_URL)]
            plan = None
            for cand_model, cand_url in candidates:
                for plan_try in range(2):
                    praw = await chat(client, cand_model, prompt,
                                      max_tokens=3000, temperature=0.2, tries=5,
                                      url=cand_url)
                    plan = parse_planner(praw)
                    if plan:
                        break
                    log(f"planner response unparseable "
                        f"({cand_model}@{cand_url} try {plan_try + 1}/2)")
                if plan:
                    if (cand_model, cand_url) != (PLANNER_MODEL, PLANNER_URL):
                        log(f"planner escalated to {cand_model}@{cand_url}")
                    STICKY_CANDIDATES["PLANNER"] = (cand_model, cand_url)
                    break
            plan_files = [f for f in ((plan or {}).get("files") or [])
                          if isinstance(f, str) and (REPO / f).is_file()] if plan else []
            plan_frozen = False
            if plan and plan_files:
                # A valid LLM plan (steered by PRIORITIES.md when present)
                # wins over surface rotation — operator directives must not be
                # silently overridden by the subsystem checklist.
                mode = plan["mode"] if plan["mode"] in ("patch", "audit", "demo", "watch") else "patch"
                files = plan_files[:6]
                target_sub = subsystem_for(files)
                # Operator-frozen subsystems are off-limits even for a valid
                # LLM plan — noisy audits on done work burn iterations.
                if target_sub in ACTIVE_FROZEN_SUBSYSTEMS:
                    log(f"iter {iteration} plan targeted frozen subsystem "
                        f"{target_sub} - rerouting to operator fallback")
                    plan_frozen = True
                if mode == "audit" and not target_sub:
                    # Directive files may sit outside the surface map (e.g.
                    # lib/). Keep them — borrow only a subsystem name for
                    # bookkeeping so the audit result is recorded somewhere.
                    s = fs or next((x for x in ACTIVE_SURFACE
                                    if st.get("surface", {}).get(x["name"], {}).get("status") in (None, "pending")), ACTIVE_SURFACE[0])
                    target_sub = s["name"]
                task = plan.get("task") or f"{mode} task for iteration {iteration}"
            elif plan_frozen or ACTIVE_FALLBACK_TASKS:
                # Planner unavailable or produced no usable plan: operator
                # fallback tasks keep the run productive without an LLM.
                # Deterministic rotation keyed on the iteration counter.
                task, files = list(ACTIVE_FALLBACK_TASKS[iteration % len(ACTIVE_FALLBACK_TASKS)])
                mode = "patch" if files else "audit"
                target_sub = subsystem_for(files) or (fs["name"] if fs else "operator-directives")
                log(f"iter {iteration} operator fallback task engaged "
                    f"(mode={mode}, {len(ACTIVE_FALLBACK_TASKS)} queued)")
            elif fs:
                if plan is None:
                    log("planner unavailable - using deterministic fallback")
                # Skip subsystems with too many recent patch failures
                fs_rec = st.get("surface", {}).get(fs["name"], {})
                if fmode == "patch" and fs_rec.get("patch_attempts", 0) >= 2:
                    log(f"subsystem {fs['name']} has {fs_rec['patch_attempts']} failed patches - forcing audit")
                    mode = "audit"
                    target_sub = fs["name"]
                    task, files = audit_task(fs)
                else:
                    mode = fmode
                    target_sub = fs["name"]
                    task, files = (audit_task(fs) if fmode == "audit" else patch_task(fs, st))
            else:
                mode = "watch"
                task, files = DEFAULT_TASKS["watch"]
        task = task or f"{mode} task for iteration {iteration}"

        # Calculate target file line count for size-aware prompt
        target_file = files[0] if mode in ("patch", "demo") and files else None
        target_lines = 0
        if target_file:
            try:
                target_lines = len((REPO / target_file).read_text(errors="replace").splitlines())
                if mode in ("patch", "demo"):
                    log(f"iter {iteration} mode={mode} target={target_file} ({target_lines} lines)")
            except Exception:
                pass

        if mode == "watch":
            context = await asyncio.to_thread(watch_facts)
        else:
            context = gather_context(files)
        patch_system = ("You are a code patching assistant. "
                       "Always output the COMPLETE modified file between FILE_START and FILE_END markers. "
                       "Include every line — do NOT truncate or abbreviate. Do NOT use DIFF_START/DIFF_END.\n"
                       "OUTPUT DISCIPLINE: your ENTIRE response must be the FILE block and nothing else. "
                       "Zero prose, zero explanation, zero reasoning, zero markdown fences, "
                       "no text before FILE_START or after FILE_END. If you cannot improve the file, "
                       "output exactly: FILE_START NO_FIX FILE_END\n"
                       "CRITICAL: Do NOT translate or modify any strings. Do NOT reformat unchanged lines. "
                       "Do NOT add new validations, error messages, or method calls. Only change what was requested.") if mode in ("patch", "demo") else None
        raw, raw_reason, finish = await chat(
            client, EXECUTOR_MODEL,
            executor_prompt(mode, task, context, head, iteration,
                            target=(files[0] if mode in ("patch", "demo") and files else None),
                            target_lines=target_lines),
            url=EXECUTOR_URL,
            max_tokens=min(20000, max(6000, target_lines * 120)) if mode in ("patch", "demo") else 4000, temperature=0.2, with_reasoning=True,
            params={"extra_body": {"enable_thinking": False}},
            system=patch_system)
        if raw is None:
            log(f"iter {iteration} mode={mode} executor DOWN (no response) - backing off {backoff_seconds}s")
            await asyncio.sleep(backoff_seconds)
            idx = min(BACKOFF_SCHEDULE.index(backoff_seconds) + 1, len(BACKOFF_SCHEDULE) - 1) \
                if backoff_seconds in BACKOFF_SCHEDULE else len(BACKOFF_SCHEDULE) - 1
            backoff_seconds = BACKOFF_SCHEDULE[idx]
            continue
        if finish == "length":
            log(f"iter {iteration} mode={mode} TRUNCATED at max_tokens (content={len(raw or '')} reason={len(raw_reason or '')}) "
                f"- retrying once with a bigger budget")
            raw, raw_reason, finish = await chat(
                client, EXECUTOR_MODEL,
                executor_prompt(mode, task, context, head, iteration,
                                target=(files[0] if mode in ("patch", "demo") and files else None),
                                target_lines=target_lines),
                url=EXECUTOR_URL,
                max_tokens=24000 if mode in ("patch", "demo") else 6000,
                temperature=0.2, with_reasoning=True,
                params={"extra_body": {"enable_thinking": False}},
                system=patch_system)
            if raw is None:
                log(f"iter {iteration} mode={mode} executor DOWN on retry - backing off {backoff_seconds}s")
                await asyncio.sleep(backoff_seconds)
                idx = min(BACKOFF_SCHEDULE.index(backoff_seconds) + 1, len(BACKOFF_SCHEDULE) - 1) \
                    if backoff_seconds in BACKOFF_SCHEDULE else len(BACKOFF_SCHEDULE) - 1
                backoff_seconds = BACKOFF_SCHEDULE[idx]
                continue
            log(f"iter {iteration} mode={mode} retry finish={finish} content={len(raw or '')} reason={len(raw_reason or '')}")
        ed_tmp, _ = extract_diff(raw) if mode in ("patch", "demo") else (None, False)
        if mode in ("patch", "demo") and not ed_tmp and raw and finish != "length":
            # Check if the diff is buried in reasoning (some models put everything there)
            if raw_reason:
                ed_tmp, _ = extract_diff(raw_reason)
                if ed_tmp:
                    raw = raw_reason
                    log(f"iter {iteration} mode={mode} found diff in reasoning content ({len(raw_reason)}c)")
            if not ed_tmp:
                log(f"iter {iteration} mode={mode} no diff found in output (content={len(raw or '')} reason={len(raw_reason or '')}) "
                    f"- retrying with explicit format reminder")
                retry_prompt = executor_prompt(mode, task, context, head, iteration,
                                               target=(files[0] if files else None),
                                               target_lines=target_lines)
                retry_prompt += ("\n\nCRITICAL: Output the COMPLETE modified file between FILE_START and FILE_END markers. "
                                "Include EVERY line of the file with your changes applied. Do NOT truncate.\n"
                                "Do NOT use DIFF_START/DIFF_END — raw diffs are rejected because context lines don't match.\n"
                                "CONSTRAINTS: Do NOT translate/modify strings. Do NOT reformat unchanged lines. "
                                "Do NOT add new validations/error messages. Only change what was requested.")
                raw2, raw_reason2, finish2 = await chat(
                    client, EXECUTOR_MODEL,
                    retry_prompt,
                    max_tokens=24000, temperature=0.2, with_reasoning=True,
                    params={"extra_body": {"enable_thinking": False}},
                    system="Output the complete modified file between FILE_START and FILE_END. "
                           "Do NOT translate strings, reformat code, or add new validations.",
                    url=EXECUTOR_URL)
                if raw2:
                    raw, raw_reason, finish = raw2, raw_reason2, finish2

        if os.environ.get("LOOP_DEBUG"):
            (ROOT / f"raw-planner-{iteration}.txt").write_text(praw or "(planner empty)")
            (ROOT / f"raw-executor-{iteration}.txt").write_text(raw or "(executor empty)")
            (ROOT / f"raw-executor-{iteration}-reason.txt").write_text(raw_reason or "(no reasoning)")
        if not raw:
            log(f"iter {iteration} mode={mode} executor produced empty content "
                f"(reasoning_len={len(raw_reason or '')})")

        ed, _ = extract_diff(raw) if mode in ("patch", "demo") else (None, False)
        verdict, vreason = "approve", "LLM review skipped (content gates only)"
        outcome = "ok"
        detail = ""
        if verdict == "reject":
            outcome = "failed"
            detail = f"reviewer rejected: {vreason}"
            st["consecutive_failures"] = st.get("consecutive_failures", 0) + 1
            if st["consecutive_failures"] >= 2:
                st["forced_audit"] = True
            if mode == "audit":
                mark_surface(st, target_sub, "issues")
            elif mode in ("patch", "demo"):
                mark_surface(st, target_sub, "patchfail")
            append_findings(mode, task, f"REJECTED BY REVIEWER: {vreason}", head, iteration)
        elif mode in ("audit", "watch"):
            content = extract_block(raw, "FINDINGS_START", "FINDINGS_END") or ""
            if len(content.strip()) < 20:
                content = (raw or "").strip()
            if not content:
                outcome = "no_findings"
                detail = "executor produced no findings block"
            elif re.search(r"\bno (?:issues|bugs|findings|drift|problems)\b|\bnothing (?:wrong|to report)\b", content, re.I):
                if mode == "audit":
                    mark_surface(st, target_sub, "clean")
                    outcome = "ok"
                    detail = f"subsystem {target_sub} clean ({len(content)} chars)"
                else:
                    outcome = "ok"
                    detail = "no drift found"
                append_findings(mode, task, content, head, iteration)
            else:
                if mode == "audit":
                    rec = st.setdefault("surface", {}).setdefault(target_sub, {})
                    rec["last_findings"] = content[:4000]
                    mark_surface(st, target_sub, "issues")
                    outcome = "issues"
                    detail = f"subsystem {target_sub} flagged ({len(content)} chars)"
                else:
                    outcome = "ok"
                    detail = f"appended {len(content)} chars to findings"
                append_findings(mode, task, content, head, iteration)
        elif mode in ("patch", "demo"):
            path = files[0] if files else None
            target = (REPO / path) if path and not str(path).startswith("/") else None
            ok = False
            detail = "no file targeted"
            if target and (target.is_file() or target.parent.is_dir()):
                d, is_whole = extract_diff(raw)
                if not d:
                    detail = "executor produced no DIFF_START/DIFF_END block"
                elif is_whole:
                    if not target.is_file():
                        detail = f"whole-file diff targets missing file: {path}"
                    else:
                        cur = target.read_text(errors="replace")
                        if d == cur:
                            detail = "executor produced no change"
                        else:
                            diff = unified_diff_text(path, cur, d)
                            # gate_apply runs git apply + rubocop (up to 900s) +
                            # rspec (up to 1200s) via subprocess.run — inline on
                            # the event loop this would freeze the entire server
                            # (health checks, /loop/status, all forwarded chat
                            # traffic) for the duration of the gate.
                            ok, detail = await asyncio.to_thread(gate_apply, mode, diff, iteration)
                else:
                    ok, detail = await asyncio.to_thread(gate_apply, mode, d, iteration)
            if not ok:
                outcome = "failed"
                detail = f"patch rejected: {detail}"
                st["consecutive_failures"] = st.get("consecutive_failures", 0) + 1
                if st["consecutive_failures"] >= 2:
                    st["forced_audit"] = True
                mark_surface(st, target_sub, "patchfail")
                append_findings(mode, task, f"PATCH REJECTED: {detail}", head, iteration)
            else:
                st["consecutive_failures"] = 0
                st["forced_audit"] = False
                if mode == "patch":
                    mark_surface(st, target_sub, "patched")
        else:
            outcome, detail = "failed", "unknown mode"

        st["iteration"] = iteration
        st["history"] = (st.get("history", []) + [{"iteration": iteration, "mode": mode,
                                                    "outcome": f"{outcome} {detail}"}])[-10:]
        state_save(st)
        done_n, issues_n = surface_counts(st)
        log(f"iter {iteration} mode={mode} outcome={outcome} detail={detail} "
            f"surface={done_n}/{len(ACTIVE_SURFACE)} done issues={issues_n}")
        app_state.loop_state = {
            "status": "running", "iteration": iteration,
            "detail": f"{mode} -> {outcome}: {detail}",
            "surface": f"{done_n}/{len(ACTIVE_SURFACE)} done, {issues_n} issues",
        }
        backoff_seconds = 60
        iteration += 1
        await asyncio.sleep(COOLDOWN)


# ----------------------------------------------------------------------
# ENTRY POINT (called by router /loop/start)
# ----------------------------------------------------------------------

async def run_loop(client, app_state, config):
    """Entry point called by the router's /loop/start endpoint."""
    try:
        await main(client, app_state, config)
    except asyncio.CancelledError:
        # main() already set app_state.loop_state with the real iteration
        # reached before re-raising. Re-raise again here too — swallowing
        # CancelledError would let this task finish "successfully" instead
        # of actually cancelled, which is what lifespan's
        # `contextlib.suppress(asyncio.CancelledError)` around awaiting this
        # task expects.
        log("loop cancelled")
        raise
    except Exception as e:
        # main() already recorded the accurate error state.
        log(f"loop crashed: {type(e).__name__}: {e}")


if __name__ == "__main__":
    import httpx as _httpx
    async def _standalone():
        async with _httpx.AsyncClient() as c:
            class _State:
                loop_state = {}
            await run_loop(c, _State(), {})
    asyncio.run(_standalone())
