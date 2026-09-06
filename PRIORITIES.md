# OPERATOR PRIORITIES — foodtruck-ops (rewritten 2026-09-06 — CLIENT-DEMO mandate, file-grounded)

Context: Client demo is the goal. The last thing the software needs to *show* working is the
**Integrações** module (`/integrations/edit`, owner-only). The module is ~75% built on `main`
(controller, helper, settings model, provider interfaces + mocks, edit view with per-provider
test buttons, request spec) but has three concrete demo-blocking gaps, all app-layer:

1. **Payments never touch a gateway.** `OrderPaymentController#create` builds `Payment` with a
   fake `gateway_reference: "step_#{params[:step]}"` and records it directly via
   `OrderLifecycle#record_payment!`. The real adapter seam exists — `PaymentGateway` contract +
   `MockPaymentGateway` (deterministic, offline, idempotent by order) + `MockMarketplaceProvider`,
   exercised today only by `OrderService` in specs. Nothing wires an adapter into the runtime
   checkout. Result: the "Pix/card payment" the demo shows does not actually go through a gateway.
2. **`test_connection` is cosmetic.** `IntegrationsController#test_connection` mostly checks
   "credential present" and returns `{success: true}` without calling any provider. The demo's
   "Testar Conexão" button should exercise the real mock adapter (authorize → status, OSM
   geocode, fiscal emitPlaceholder, marketplace createOrder, messaging send) and report a real
   pass/fail.
3. **Integrações is unreachable.** No link in `_nav_links.html.erb` (owner section) or
   `_footer_nav.html.erb`. The client cannot navigate to the page from the UI (only by typing
   `/integrations/edit`).

Security gap (report-only unless app-layer patchable without touching db/): credentials are
stored **plaintext JSONB** (model comment + `spec/models/integration_setting_spec.rb` pin that
contract deliberately). Do NOT flip to `encrypts` silently — it changes the storage contract;
do it only via an app-layer change that keeps the existing spec family green (strengthen, do not
weaken). If it needs a migration, report it, don't patch db/.

Constraint: this profile's gate is `rspec` with **SimpleCov minimum 95 overall AND per-file**
(enforced from `spec/spec_helper.rb`), tenant RLS via `Tenancy.with_business` (materialize lazy
relations inside the block), and factory `to_create` already nests tenancy — do NOT double-wrap.
Frozen/excluded paths never touched: `app/core/`, `spec/core/`, `spec/rls/`, `spec/i18n/`,
`docker/postgres/`, `bin/`, `db/`, `config/` (except `config/routes.rb`), `Gemfile*`,
`.gitignore`. Patches restricted to `app/`, `spec/`, `lib/`, `config/routes.rb`.

## NON-NEGOTIABLE (every patch)

- Every tenant query inside `Tenancy.with_business(business)`; lazy relations materialized
  inside the block. Never run AR queries on tenant tables outside the block (RLS `uuid: ""`).
- Gate after every patch: rspec 0 failures + SimpleCov ≥95% overall AND per-file.
- NEVER weaken a spec. Prefer extending an existing spec to cover new branches.
- Do NOT translate/modify UI strings outside `config/locales/pt-BR.yml` (and the new nav link
  translation belongs there).
- The demo is offline-first: all wiring MUST use the deterministic mock adapters, never a real
  external provider; no network calls, no external SDKs.

## DIRECTIVE ft-int-1 — Wire the mock payment gateway into the runtime checkout (PATCH MODE, standing)

Target files: `app/verticals/foodtruck/controllers/order_payment_controller.rb`,
`app/verticals/foodtruck/services/order_lifecycle.rb`,
`app/verticals/foodtruck/services/order_service.rb`,
`app/verticals/foodtruck/models/payment.rb`,
`app/integrations/payment_gateway.rb`, `app/integrations/mock_payment_gateway.rb`.

Make the checkout actually exercise `PaymentGateway#authorize`/`capture` (and refund on capture
failure) with `MockPaymentGateway` as the runtime default. Acceptance:

1. `OrderPaymentController#create` (or `OrderLifecycle#record_payment!`) calls the gateway with
   the order as reference; on success the `Payment` record persists the adapter-provided
   `auth_token`/reference as `gateway_reference` (REAL value, not `"step_#{step}"`), and the
   existing "duplicate payment / exceeds balance" invariants still hold (attempting the same
   order twice does not double-settle — keep the payment-sum lock).
2. On capture failure, a refund is issued through the gateway AND the payment is NOT recorded as
   successful (no double-count). Follow the `OrderService` fallback pattern.
3. Where adapters come from stays app-layer: `IntegrationSetting` `"payment_gateway"` enabled →
   `MockPaymentGateway`; disabled/unset → still `MockPaymentGateway` for the demo (never a
   stubbed `nil` — the flow must keep working). Selecting a concrete provider by settings is fine.
4. Specs: extend `spec/services/order_service_spec.rb` (or the request spec) so a PATCH/CREATE
   payment against the mock asserts: gateway called, real `gateway_reference` stored, duplicate
   payment rejected, capture-failure → refund recorded and payment not settled. All green with
   the gate.

## DIRECTIVE ft-int-2 — Integrações reachable + "Testar Conexão" exercises the real adapters (PATCH MODE, standing)

Target files: `app/verticals/foodtruck/controllers/integrations_controller.rb`,
`app/verticals/foodtruck/helpers/integrations_helper.rb`,
`app/views/layouts/_nav_links.html.erb`, `app/views/layouts/_footer_nav.html.erb`,
`config/locales/pt-BR.yml` (+ `en.yml`), `app/integrations/*`.

1. Add an "Integrações" link to the owner nav (`_nav_links.html.erb` owner section) and to the
   footer for owner role when the page is hidden on mobile, routed to `edit_integrations_path`.
   Translation key under `layouts.nav.integrations`.
2. Make `test_connection` actually run the matching adapter against the saved settings and the
   **mock/OSM** provider (offline): payment gateway → `MockPaymentGateway.authorize` + `.status`
   (idempotent assertion); maps → `OsmMapsProvider.geocode` on a fixed address;
   fiscal → `MockFiscalProvider` placeholder emit; marketplace → `MockMarketplaceProvider.create_order`;
   messaging → `MockMessagingProvider.send` (or a safe binding check). Return
   `{success: true/false, message: real}` and keep the JS `integrations#testConnection` handler
   as-is. Credentials no longer *required* to pass for the mock (mocks are deterministic) — only
   genuine adapter failures (bad settings shape, raised AdapterError) are red.
3. Extend `spec/requests/integrations_spec.rb`: test_connection for each provider returns 200
   JSON with `success` when the mock runs; a forced bad setting returns `success: false`. Provider
   list stays `IntegrationSetting::PROVIDER_KEYS`.

## DIRECTIVE ft-int-3 — Credentials at-rest audit (AUDIT first, PATCH only if app-layer-safe)

Report (findings only) where `integration_settings.credentials` is read/written and whether
`encrypts :credentials` can be enabled with **no migration and no spec weakening**
(`spec/models/integration_setting_spec.rb` pin must be strengthened to assert ciphertext, not
weakened). If a migration would be required, report as operator-side and move on. Do not attempt
a `db/` change.

## DIRECTIVE ft-int-4 — Demo-flow regression watch (AUDIT, intermittent)

Each iteration when the patch directives have nothing left, audit the client-demo path from
`docs/DEMO.md` (pos → checkout → payment → kitchen → daily report → cash register) for gaps that
would embarrass the demo, and report file+line. This keeps the loop productive without inventing
patch work beyond the mandate.

## Standing rules

- ONE patch or ONE audit per iteration, always gated. Re-hat same index when done.
- Surface complete is NOT a reason to stop; the per-file coverage fallback keeps landing real
  work until the operator deletes this file.
- If a directive stalls repeatedly on the same file (no DIFF / gate red), the stall-expiry
  retries later — do NOT weaken the spec or silence the gate to force a pass.
- Retirement happens ONLY when PRIORITIES.md is deleted.