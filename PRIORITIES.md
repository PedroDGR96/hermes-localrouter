# Operator priorities — work IN ORDER, one per iteration

Context: this repo (garage-ops) is a fork of foodtruck-ops-v2 that fell behind.
The reference implementation for each directive below lives at
`/home/pedrp/Desktop/foodtruck-ops-v2`. Read the reference file AND its spec
file first (`spec/**` mirrors `app/**`), then port. Do NOT invent behavior —
port what the reference does, adapted to this repo's naming.

## 1. Port transactional payments + partially_paid into order-lifecycle
Reference: `/home/pedrp/Desktop/foodtruck-ops-v2/app/services/order_lifecycle.rb`
Port: `record_payment!` wrapped in a transaction with `order.lock!` (prevents
concurrent double-pay), paid-sum computed inside the transaction after saving,
support for `partially_paid` payment_status (plain varchar column — NO
migration needed), cancel allowed from `partially_paid`.
Acceptance: ported specs from
`foodtruck-ops-v2/spec/services/order_lifecycle_spec.rb` covering concurrent
payment protection and partial payments pass here; full rspec green; rubocop
clean. Commit prefix: `phase-a:`.

## 2. Port cart line dedup + tenant guard into cart-checkout
Reference: `/home/pedrp/Desktop/foodtruck-ops-v2/app/services/order_cart.rb`
Port: `find_existing_line` + `same_addon_set?` (addon-aware line merging),
cross-tenant customer guard (raise unless `customer.business_id ==
order.business_id`), `order.order_item_addons.reload` before total recompute.
Acceptance: ported specs from
`foodtruck-ops-v2/spec/services/order_cart_spec.rb` pass; full rspec green;
rubocop clean. Commit prefix: `phase-a:`.

## 3. Port audit_log normalization + daily_report query fixes
References: `/home/pedrp/Desktop/foodtruck-ops-v2/app/models/audit_log.rb`,
`/home/pedrp/Desktop/foodtruck-ops-v2/app/services/daily_report.rb`
Port: metadata key normalization on init (`transform_keys(&:to_sym)` when
string keys present), nil-safe report sums, `.distinct(:order_id)` on the
paying-customers query, deterministic top-products ordering
(`Arel.sql("SUM(line_total) DESC")`).
Acceptance: ported spec cases pass; full rspec green; rubocop clean.
Commit prefix: `phase-a:`.

## Rules for all directives
- One directive per iteration, and keep patches SMALL: prefer several small
  iterations over one big rewrite. Port method-by-method; never regenerate a
  whole file when a surgical change suffices.
- Every line you touch needs a spec — the coverage gate rejects otherwise.
- HARD RULE: a directive that fails its gate TWICE must be parked immediately:
  append findings to WORK_LOG.md and move to the next directive. Do not retry
  a parked directive unless an audit produced new information.
- Never touch Gemfile, migrations, structure.sql, or config/.
- Never modify files outside app/ and spec/ except WORK_LOG.md append.
- When ALL three directives are done (or parked), append "PHASE-A COMPLETE"
  (noting which were parked) to WORK_LOG.md and return to normal planning.
