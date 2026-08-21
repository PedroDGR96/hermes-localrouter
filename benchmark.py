#!/usr/bin/env python3
"""Benchmark qwen3.8-9b vs qwen3.6-14b-a3b-fablevibes as executor."""
import asyncio
import httpx
import json
import re
import subprocess
import time
from pathlib import Path

ROUTER = "http://localhost:8000/v1/chat/completions"
REPO = Path("/home/pedrp/Área de trabalho/Traycer Workspace/foodtruck-ops")

MODELS = [
    "qwen3.8-27b-opus-distill",
]

# 3 real tasks with actual file contents
TASKS = [
    {
        "name": "add-email-validation",
        "mode": "patch",
        "task": "Add email format validation to the User model",
        "files": ["app/models/user.rb"],
        "target": "app/models/user.rb",
    },
    {
        "name": "fix-payment-rounding",
        "mode": "patch",
        "task": "Fix floating point comparison in Order#payment_status_consistent by using BigDecimal",
        "files": ["app/models/order.rb"],
        "target": "app/models/order.rb",
    },
    {
        "name": "audit-order-lifecycle",
        "mode": "audit",
        "task": "Audit the order lifecycle subsystem for bugs, RLS violations, and missing coverage",
        "files": ["app/services/order_lifecycle.rb", "app/services/order_service.rb", "app/models/order.rb"],
        "target": None,
    },
]


def read_file(rel):
    p = REPO / rel
    if p.exists():
        return p.read_text(errors="replace")[:8000]
    return ""


from loop import normalize_diff, extract_diff as loop_extract_diff

def extract_diff(raw):
    """Use the loop's extract_diff for consistency."""
    result = loop_extract_diff(raw)
    if isinstance(result, tuple):
        return result[0]
    return result
    if not raw:
        return None
    blocks = re.findall(r"DIFF_START(.*?)DIFF_END", raw, re.S)
    fences = re.findall(r"```diff\s*\n(.*?)```", raw, re.S)
    candidates = list(blocks) + list(fences)
    for c in reversed(candidates):
        c = c.strip()
        if not c:
            continue
        has_headers = "\n--- a/" in c or c.startswith("--- a/")
        has_hunks = re.search(r"^@@ -\d+", c, re.M)
        if has_headers or has_hunks:
            return c
    return None


def extract_findings(raw):
    if not raw:
        return None
    m = re.search(r"FINDINGS_START(.*?)FINDINGS_END", raw, re.S)
    if m:
        return m.group(1).strip()
    return None


def build_prompt(task):
    context_parts = []
    for f in task["files"]:
        content = read_file(f)
        if content:
            context_parts.append(f"--- FILE: {f} ---\n{content}")
    context = "\n".join(context_parts)

    mode_instr = {
        "audit": "Analyze the files/context and produce FINDINGS as a concise bullet list of concrete issues. Wrap output between FINDINGS_START and FINDINGS_END.",
        "patch": "Fix the issue by producing a minimal unified diff. The FIRST line must be DIFF_START, the LAST line DIFF_END, and between them ONLY the diff. Example:\nDIFF_START\ndiff --git a/app/models/foo.rb b/app/models/foo.rb\n--- a/app/models/foo.rb\n+++ b/app/models/foo.rb\n@@ -1,3 +1,4 @@\n class Foo < ApplicationRecord\n+  validates :name, presence: true\n end\nDIFF_END",
    }[task["mode"]]

    target_line = f"\nTARGET FILE: {task['target']}\n" if task["target"] else ""
    return f"""You are the executor in an autonomous loop on the Rails 8 POS app at {REPO} (HEAD=abc123, iteration 1).
Task from planner: {task['task']}
{target_line}
Context:
{context or "(no file context provided)"}
{mode_instr}"""


async def call_model(client, model, prompt, max_tokens=8000):
    body = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0.2,
        "extra_body": {"enable_thinking": False},
    }
    t0 = time.time()
    try:
        r = await client.post(ROUTER, json=body, timeout=120)
        r.raise_for_status()
        resp = r.json()
        elapsed = time.time() - t0
        msg = resp["choices"][0]["message"]
        content = msg.get("content") or ""
        reasoning = msg.get("reasoning_content") or ""
        if not content and reasoning:
            content = reasoning
        usage = resp.get("usage", {})
        return {
            "ok": True,
            "content": content,
            "reasoning_len": len(reasoning) if reasoning else 0,
            "content_len": len(content),
            "tokens_in": usage.get("prompt_tokens", 0),
            "tokens_out": usage.get("completion_tokens", 0),
            "tokens_total": usage.get("total_tokens", 0),
            "elapsed": round(elapsed, 1),
            "finish": resp["choices"][0].get("finish_reason", ""),
        }
    except Exception as e:
        return {"ok": False, "error": str(e), "elapsed": round(time.time() - t0, 1)}


def check_diff_apply(diff_text, task):
    """Try git apply --check on the diff."""
    if not diff_text:
        return False, "no diff extracted"
    # Use the loop's normalize_diff (handles empty lines, hunk counts, prefixes)
    diff_text = normalize_diff(diff_text)
    if not diff_text.endswith("\n"):
        diff_text += "\n"

    # Debug: save the diff
    debug_path = f"/tmp/bench-{task['name']}.diff"
    Path(debug_path).write_text(diff_text)
    print(f"  [debug] Diff saved to {debug_path} ({len(diff_text)} chars)")
    print(f"  [debug] First 3 lines: {chr(10).join(diff_text.split(chr(10))[:3])}")

    # Write to temp file and try apply --check
    tmp = Path("/tmp/bench-test.diff")
    tmp.write_text(diff_text)
    # Create a branch, try apply, rollback
    subprocess.run(["git", "checkout", "-b", "bench-test"], cwd=str(REPO),
                   capture_output=True, timeout=10)
    try:
        rc, out = subprocess.run(
            ["git", "apply", "--check", str(tmp)],
            cwd=str(REPO), capture_output=True, text=True, timeout=10
        ).returncode, ""
        # Actually get the output
        result = subprocess.run(
            ["git", "apply", "--check", str(tmp)],
            cwd=str(REPO), capture_output=True, text=True, timeout=10
        )
        if result.returncode == 0:
            return True, "apply --check passed"
        else:
            return False, result.stderr[:200]
    finally:
        subprocess.run(["git", "checkout", "-f", "main"], cwd=str(REPO),
                       capture_output=True, timeout=10)
        subprocess.run(["git", "branch", "-D", "bench-test"], cwd=str(REPO),
                       capture_output=True, timeout=10)


async def run_benchmark():
    results = {}
    async with httpx.AsyncClient() as client:
        for model in MODELS:
            results[model] = []
            for task in TASKS:
                prompt = build_prompt(task)
                print(f"\n{'='*60}")
                print(f"Model: {model} | Task: {task['name']} ({task['mode']})")
                print(f"{'='*60}")

                res = await call_model(client, model, prompt)
                if not res["ok"]:
                    print(f"  ERROR: {res['error']}")
                    results[model].append({"task": task["name"], "model": model, "error": res["error"]})
                    continue

                print(f"  Tokens: {res['tokens_in']}in/{res['tokens_out']}out | Time: {res['elapsed']}s | Finish: {res['finish']}")
                print(f"  Content length: {res['content_len']} | Reasoning: {res['reasoning_len']}")

                if task["mode"] == "patch":
                    diff = extract_diff(res["content"])
                    if diff:
                        print(f"  Diff found: {len(diff)} chars")
                        applies, msg = check_diff_apply(diff, task)
                        print(f"  git apply --check: {'PASS' if applies else 'FAIL'} — {msg}")
                    else:
                        print(f"  NO DIFF FOUND in output")
                        applies = False
                        msg = "no diff"
                else:
                    findings = extract_findings(res["content"])
                    applies = bool(findings)
                    msg = f"findings: {len(findings)} chars" if findings else "no findings block"
                    print(f"  Findings: {msg}")

                results[model].append({
                    "task": task["name"],
                    "model": model,
                    "mode": task["mode"],
                    "tokens_in": res["tokens_in"],
                    "tokens_out": res["tokens_out"],
                    "elapsed": res["elapsed"],
                    "finish": res["finish"],
                    "diff_found": diff is not None if task["mode"] == "patch" else None,
                    "apply_pass": applies,
                    "apply_msg": msg,
                    "full_content": res["content"],
                })

    # Summary
    print(f"\n\n{'='*60}")
    print("BENCHMARK SUMMARY")
    print(f"{'='*60}")
    print(f"{'Model':<40} {'Tasks':>6} {'Diff OK':>8} {'Apply':>8} {'Avg Tok':>8} {'Avg Time':>8}")
    print("-" * 80)
    for model in MODELS:
        r = results[model]
        tasks = len(r)
        diff_ok = sum(1 for x in r if x.get("diff_found"))
        apply_pass = sum(1 for x in r if x.get("apply_pass"))
        avg_tok = sum(x.get("tokens_out", 0) for x in r) / max(tasks, 1)
        avg_time = sum(x.get("elapsed", 0) for x in r) / max(tasks, 1)
        print(f"{model:<40} {tasks:>6} {diff_ok:>8} {apply_pass:>8} {avg_tok:>8.0f} {avg_time:>7.1f}s")

    # Save results
    out = Path("/home/pedrp/Área de trabalho/hermes-localrouter-main/benchmark-results.json")
    out.write_text(json.dumps(results, indent=2))
    print(f"\nResults saved to {out}")


if __name__ == "__main__":
    asyncio.run(run_benchmark())
