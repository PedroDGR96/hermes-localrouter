# PRIORITIES — foodtruck-ops-v2 overnight polish run

B4 vertical migration is COMPLETE (steps 1–3 pushed). Tonight is hardening:
characterization specs + security audits. Work IN ORDER, one directive per
iteration. Every patch MUST end with the full docker-compose rspec gate green
or be reverted. Never touch app/core/**, spec/core/**, config/**, db/**,
Gemfile*, or any file under app/ (only spec/** additions are allowed for
patch mode tonight).

Rules for patch directives:
- ONLY create/extend files under spec/. Never modify app code while operator
  is away.
- Specs must characterize CURRENT behavior (they have to pass immediately).
  Use existing factories (spec/factories); wrap queries in
  Tenancy.with_business(business) { ... }.
- One spec file or one describe-block per iteration. Small diffs only.

## DIRECTIVE night-1 — order money-math characterization

Create spec/services/order_characterization_spec.rb: total = sum(item
quantity * unit_price) + item addons; assert a two-item order with one addon
computes the expected total via OrderService or Order#total_cost (read the
code first to learn the real API — do not guess method names).

## DIRECTIVE night-2 — cash ledger invariant

Create spec/services/cash_ledger_characterization_spec.rb: opening a register
starts balance at its opening_float; each movement updates balance per its
kind (in/out); closing sums match movements (read CashRegisterService /
CashRegisterLedger first).

## DIRECTIVE night-3 — tenancy fence characterization

Create spec/models/business_scoped_characterization_spec.rb: BusinessScoped
models get a default scope on business_id; Current.business_id! raises when
unset. Pure model-level assertions, no HTTP.

## DIRECTIVE night-4 — SECURITY AUDIT: policies coverage

Audit mode. For every app/verticals/foodtruck/controllers/*_controller.rb,
check the corresponding Pundit policy exists AND authorize! is called before
the first mutation. List any controller action that loads a record by params
[:id] without a visible authorize call. Findings only, no patches.

## DIRECTIVE night-5 — payment state machine characterization

spec/verticals/foodtruck/models/payment_characterization_spec.rb: valid
transitions (pending→completed, pending→failed), invalid ones raise/skip.
Read app/verticals/foodtruck/models/payment.rb first.

## DIRECTIVE night-6 — SECURITY AUDIT: strong params & exposure

Audit mode. Sweep vertical controllers for permit() lists allowing fields
that should never be client-settable (business_id, user_id, status on
money objects). Report exact file+line. Findings only.

## DIRECTIVE night-7 — order event trail characterization

spec/verticals/foodtruck/models/order_event_characterization_spec.rb:
creating an order writes an initial event; status changes append events in
order. Verify against real callbacks first.

## DIRECTIVE night-8 — SECURITY AUDIT: RLS escape hatches

Audit mode. Search vertical models for .unscoped, find_by(id:) without
business scope in class methods, and raw SQL. Report every hit with context.
Findings only.

When ALL directives are done, return this result verbatim in your plan JSON:
{"mode":"audit","task":"all night directives complete","files":[]}
