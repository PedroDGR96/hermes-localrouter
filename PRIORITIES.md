# Operator priorities — work IN ORDER, one per iteration

Repo: /home/pedrp/Desktop/foodtruck-ops-v2 (target). Reference repo (read-only):
/home/pedrp/Área de trabalho/Traycer Workspace/garage-ops — commit 278b221
("Garage polish rounds 1-10") holds the reference implementations and specs.
Port each feature into foodtruck-ops-v2 with specs, keep bin/ci green
(rubocop + brakeman + rspec, 95% per-file coverage floor). Commit prefix: `phase-a:`.

## 1. Order list status filter tabs
Reference: garage app/controllers/orders_controller.rb line 7 (`where(status: params[:status])`),
garage app/views/orders/index.html.erb (filter tabs block), garage spec/requests/orders_spec.rb (+30 lines).
Port: status filter in OrdersController#index + filter tab UI on orders index; port/adapt the orders_spec filter examples.
Acceptance: filtering by each status works, combined with existing pagination; full bin/ci green.

## 2. Weekly revenue/orders on dashboard
Reference: garage app/controllers/home_controller.rb (+4 lines), garage app/views/home/index.html.erb,
garage spec/requests/home_spec.rb (+12 lines).
Port: weekly aggregates (revenue, order count) computed in HomeController#index and displayed on the dashboard.
Acceptance: dashboard shows week-to-date numbers; home_spec covers them; bin/ci green.

## 3. Print button + print CSS on order ticket
Reference: garage app/views/orders/_ticket.html.erb (+7/-1), garage app/assets/tailwind/application.css (+6).
Port: print button on the ticket partial and the @media print CSS rules.
Acceptance: ticket renders print controls; spec asserts button presence; bin/ci green.

## 4. Customer stats on customers index
Reference: garage app/controllers/customers_controller.rb (+5 lines: order_count, total_spent),
garage app/views/customers/index.html.erb.
Port: per-customer order count and total spent columns.
Acceptance: customers index shows both stats; request spec covers aggregation incl. zero-order customer; bin/ci green.

## 5. Date navigation on daily report
Reference: garage app/views/daily_reports/show.html.erb (+8/-3 prev/next day links),
garage spec/requests/daily_reports_spec.rb (+12 lines).
Port: previous/next day navigation around the report date.
Acceptance: nav links move ±1 day; daily_reports_spec covers both directions; bin/ci green.

## 6. POS link on customer show
Reference: garage app/views/customers/show.html.erb (+1 line).
Port: link from customer page to POS/new-order flow pre-filled with that customer.
Acceptance: link present and routes correctly; covered by an existing or new request spec; bin/ci green.

## Explicitly skipped (do NOT port)
- payment_status column on orders list — foodtruck already has it (app/views/orders/index.html.erb lines 16/34).
- Standalone PaymentsController — foodtruck's order_payment_controller.rb already covers payment UX.

## Rules for all directives
One directive per iteration; small surgical patches; spec every touched line; park after 2 gate
failures and log to WORK_LOG.md; never touch Gemfile/migrations/structure.sql/config EXCEPT where a
directive explicitly says so; append "PHASE-A3 COMPLETE" to WORK_LOG.md when all directives are done.
