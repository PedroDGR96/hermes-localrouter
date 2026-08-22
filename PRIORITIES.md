# OPERATOR PRIORITIES — foodtruck-ops-v2 (updated 2026-08-22 evening)

Context: security hardening program in progress (CIS PostgreSQL + OWASP).
Branches sec/rls-force-audit and sec/no-superuser-runtime-owner are MERGED.
Protected paths (never modify, never plan against): spec/rls/, spec/i18n/,
spec/core/, docker/postgres/, bin/. The gate is bin/ci equivalent
(rubocop + brakeman + rspec, 657 examples, 95% per-file coverage floor).

## DIRECTIVE sec-a1 — SECURITY AUDIT: statement timeout exposure

Audit mode. Search app/ and lib/ for raw SQL or long-running loops that could
run unbounded (find_each without batch limits on hot paths, raw execute(),
while-loops over relations). Report file+line and why a statement_timeout of
30s would or would not break them. Findings only.

## DIRECTIVE sec-a2 — SECURITY AUDIT: PUBLIC schema privileges

Audit mode. Report any migration or db-prepare code that creates objects in
schemas other than public, grants to roles other than app/migrator/app_owner,
or alters default privileges. Baseline: REVOKE CREATE ON SCHEMA public FROM
PUBLIC should hold. Findings only.

## DIRECTIVE sec-a3 — TLS readiness inventory

Audit mode. List every place DATABASE_URL is assembled or consumed (compose
files, bin/ci, bin/db-prepare, config/database.yml, GH workflow, docs). For
each, state whether adding ?sslmode=require would flow through cleanly.
Findings only.

## DIRECTIVE sec-a4 — audit_logs tamper surface

Audit mode. Find every write path to audit_logs (model callbacks, services)
and confirm none performs #update/#destroy on audit rows. Also report whether
the app role could UPDATE/DELETE audit rows at the SQL level if asked (check
bin/db-prepare grant statements). Findings only.

## DIRECTIVE pol-c1 — policy spec completion (PATCH MODE, one per iteration)

Patch mode. Write ONE missing policy spec per iteration in spec/policies/
following the pattern of spec/policies/order_policy_spec.rb: owner role
allowed, other business denied, non-owner role denied. Missing policies:
category, customer, menu_record, product_addon_group, product_addon,
product_variant, daily_report, business, user. Read the policy class first;
wrap data setup in Tenancy.with_business(business). NEVER edit files under
spec/rls/ or spec/i18n/.

## DIRECTIVE lc-g1 — lifecycle transition inventory

Audit mode. From OrderLifecycle plus order/payment/delivery/kitchen status
models, enumerate every legal and illegal status transition as a table
(from → to → allowed? → who). Output markdown table in findings. This seeds
an exhaustive matrix spec later. Findings only.

## DIRECTIVE n1-hunt — query budget baseline

Audit mode. For kitchen board render and menu index render, list every query
issued (from logs or code reading) and flag N+1 patterns (per-item product/
variant/addon loads inside view loops). Report candidate includes() fixes.
Findings only.

When ALL directives are done, return this result verbatim in your plan JSON:
{"mode":"audit","task":"all operator directives complete","files":[]}
