# Sales Report Calculation Review

**Status:** Source review plus safe frontend safeguards; production data has not been reconciled
**Reviewed:** 2026-12-02; follow-up: 2026-12-03
**Scope:** Sales Overview, Cash Drawer, Profit & Loss, and Zakat tabs

## Executive summary

The report's arithmetic cannot be considered fully verified yet. Some displayed differences are calculated correctly from the numbers shown, but several report fields do not use compatible definitions or complete inputs.

The most important confirmed issue is the active warehouse-backed Cash Drawer calculation. It currently calculates expected cash as:

```text
opening cash + rows marked payment_method=CASH (sum of invoice total) - approved cash expenses
```

The response does not return cash settlements, cash refunds, or cash-in/out movements, although the frontend displays cards for them. The frontend consequently reads those missing fields as zero. The cash-sales query also does not isolate real sales or use the amount actually collected.

For the example previously supplied:

```text
Opening Cash        PKR 281,860
Shift Cash Sales    PKR 159,900
Cash Expenses      -PKR   8,240
Visible total       PKR 433,520
Displayed expected  PKR 464,520
Unexplained amount  PKR  31,000
```

The displayed difference is arithmetically correct relative to the displayed expected amount:

```text
PKR 449,760 closing - PKR 464,520 expected = -PKR 14,760
```

That does **not** prove the expected amount is correct. The PKR 31,000 cannot be assigned to a specific transaction without the matching API response and transaction rows.

## Active report path

The POS backend proxies `/api/reports/sales` and `/api/reports/shifts` to the warehouse service. There is no legacy calculation fallback if that service is unavailable. The frontend Sales report reads sales, financial, and shift-session data from separate report calls.

Relevant implementation:

- [POS report proxy](../../backend/petzoneSoftware-backend/routes/reports.js)
- [Warehouse report controller](../controllers/warehouseReportsController.js)
- [Warehouse query service](../services/warehouse/reportQueryService.js)
- [Sales report UI](../../petzone-pos-frontend/app/dashboard/reports/sales/page.js)

## Cash Drawer — selected period

The intended per-session reconciliation should use cash movements, not total invoice value:

```text
Expected cash =
  opening cash
  + cash actually collected from sales
  + cash collected from credit settlements
  + approved cash-in
  - cash refunds actually paid
  - approved cash-out
  - approved cash expenses

Difference = entered closing cash - expected cash
```

The exact business rules for voids, exchanges, and unsettled/open sessions still need confirmation.

| Displayed field | Current source/formula | Finding |
|---|---|---|
| Opening Cash | Sum of `initial_cash` for matching shift sessions; if none, frontend may fall back to the current active shift | It is an aggregate over sessions, not a live drawer balance. The fallback can make a historical period appear to have an opening amount from the current shift. |
| Shift Cash Sales | Warehouse sums `fact_sales.total` where `payment_method = 'CASH'` | It sums invoice total rather than cash tender collected. It does not exclude settlement/refund records or explicitly handle partial payments. |
| Cash Settlements | Frontend reads `shiftTotals.cash_settlements` | The warehouse shift response does not provide this field; frontend defaults it to zero. |
| Cash Refunds | Frontend reads `shiftTotals.cash_refunds` | The warehouse shift response does not provide this field; frontend defaults it to zero. |
| Cash In / Cash Out | Frontend reads movement totals | The warehouse response and current warehouse facts do not provide cash-movement totals; frontend defaults them to zero. |
| Cash Expenses | Sum of approved cash expense vouchers inside the session boundaries | This input is present, but still needs row-level checks for date, scope, user, and approval changes. |
| Expected in Drawer | Warehouse computes `initial_cash + cash_sales - cash_expenses` | Confirmed incomplete: settlements, refunds, and movements are not separate terms. Its cash-sales input may also include amounts that are not cash collected. |
| Closing Cash | Sum of entered `final_cash` | Open sessions have no closing amount. The frontend currently turns missing numeric values into zero. |
| Difference | Sum of closed-session `final_cash - expected_cash` | The subtraction is correct for a closed session with valid inputs; it inherits all input errors. Missing/open-session differences can display as zero rather than “not closed.” |

Additional confirmed risks:

1. Shift `bill_count` and `total_sales` count/sum all completed fact rows in the session, without excluding refunds and settlements.
2. Cash/card/mobile/credit session totals use the same broad completed-row approach. The cash query uses `f.total`, not `f.payment_amount` or a tender-specific collected amount.
3. The warehouse shift report returns only sessions, opening cash, cash sales, expenses, total sales, closing cash, expected cash, and difference. It has no cash-settlement/refund/movement fields for the frontend cards.
4. `syncShiftSessions` passes no timestamp columns to the incremental ETL predicate. Normal incremental sync therefore selects existing sessions by ID watermark, not by updated timestamp. A previously synced session can retain stale status, closing cash, or other final values until a backfill/window rebuild refreshes it.
5. Session `date_key` is derived from the source `actual_start_time` without converting it to the report timezone, while UTC boundary fields are converted separately. This can put a session on a different report date when the source server timezone is not the business timezone.
6. The Sales page now passes the Shift Start/End values to the shift-session report request, where they intersect with the selected report period. This filter still needs runtime verification.

### Follow-up changes

- The Sales page now detects when settlement, refund, and cash-movement totals are absent from the warehouse response. It shows those components as unavailable and withholds the expected-cash and difference figures instead of presenting a partial calculation as a complete reconciliation.
- Shift Start/End selections are now included in the shift-session report request.
- The warehouse report/sync files already had concurrent uncommitted changes when work resumed. They were preserved and not modified; the missing warehouse fields and calculation defects above therefore remain unresolved.

## Sales Overview cards

| Card | Current calculation | Calculation/definition concern |
|---|---|---|
| Sales Revenue / Product Sales (Invoiced) | Product revenue from daily aggregates; clinic revenue is added in the UI when “Include Clinic Revenue” is checked | Product revenue is discount-adjusted; it is not the same measure as the financial report’s `gross_sales`. The displayed sales count is product-sale transactions and does not add clinic-only transactions. |
| Sales Before Discount | Displayed revenue plus product and (when enabled) clinic discount | The arithmetic is straightforward, but it should be checked against source invoice subtotal/discount/tax rules, especially when discounts span product and clinic lines. |
| Money Collected | Sale collections + settlements - aggregate refund amount | Includes all tenders, not only cash. Settlements may relate to sales from earlier periods, so period collection can exceed period revenue. The refund amount includes non-exchange refunds without verifying that money was actually paid out in the same tender. |
| Still Outstanding | Original credit amount on sales in the period | Settlements are shown separately but not subtracted from this balance. This is not a true remaining balance unless no credit has been recovered. |
| Gross Profit | Product revenue - COGS; clinic revenue is added when clinic is included | Clinic is treated as having no cost. Refund sign and returned-item COGS treatment need transaction-level verification. |
| Expenses | Financial report expense total | The warehouse financial report includes both `APPROVED` and `PENDING` expense vouchers. This differs from Cash Drawer, which includes approved cash expenses only; pending expenses may not belong in realized profit. |
| Operating Result | Revenue - expenses | It does not subtract COGS or add other income. This is a sales-minus-expenses subtotal, not net operating profit. |
| Net Profit | Gross profit + returned `totalIncome` - expenses in the frontend | The warehouse response does not expose `totalIncome`; the frontend therefore treats it as zero. The warehouse financial report also calculates net profit as gross profit minus expenses. |
| Cash Sales / Card Sales | Product revenue grouped by payment classification | These represent invoice revenue by payment group, not necessarily tender actually collected. Partial-payment rows are grouped as `PARTIAL` rather than split across actual cash/card tenders. Mobile payment has no dedicated KPI card. |
| Credit Sales | Revenue grouped as fully credit | It is the invoice amount, not the remaining receivable. |
| Partial Sales | Partial invoice total, with partial amount collected and due shown separately | The method/tender used for the collected portion is not represented in this card, so it cannot reconcile directly to Cash Sales or Card Sales. |
| Credit Recovered | Sum of settlement amounts and settlement count | It is a period recovery measure and can apply to invoices from earlier periods; do not subtract it from current-period revenue. It is not currently subtracted from Still Outstanding. |
| Refunds Issued | Aggregate refund amount and count | The ETL refund classifier does not inspect `RET-%` invoice numbers. Refund records not marked through the configured payment method/type may be treated as ordinary sales or omitted from refunds. Refund tender/sign rules still need source-data validation. |
| Discounts Given | Discount on product sales plus prorated clinic discount when clinic is enabled | The intended split is prorated by product/clinic subtotal; verify it against invoice line and tax rules. |
| Avg Ticket | (product revenue - fully-credit amount) / (sale count - fully-credit count) | This is an average for non-fully-credit product sales, not average invoice value across all sales. Clinic-only transactions and refunds require explicit inclusion rules. |
| Opening Balance (top row) | Period session opening total, else current active shift opening | Same aggregate/fallback caveat as Cash Drawer. |

### Sales Overview charts and tables

| Visual | Current basis | Concern to check |
|---|---|---|
| Cash Collected vs Credit Issued | Daily product revenue, collected + settlements - refunds, and original credit amounts | “Collected” includes non-cash tenders and prior-period recoveries. It need not add up to the daily revenue because settlements/refunds are separate events. |
| Sales by Payment Method | Product/clinic revenue grouped by raw method, with partial rows grouped as `PARTIAL` | Refund rows may not appear in the payment breakdown because the query filters on sale count/clinic sales. Partial payments are not split by actual tender. The chart may not reconcile to total revenue after refunds. |
| Revenue Trend | Daily product revenue and collected | Daily trend does not add clinic revenue, even when the headline includes clinic. Its “collected” series includes settlements and refunds. |
| Cashier Performance | Invoiced product revenue, collected + settlements - refunds, credit, transactions; opening cash joined from sessions | Collection percentages can exceed 100% when current-period settlements recover old credit. Opening amounts are summed across sessions and are not a single opening balance. |
| Recent Transactions | Most recent 20 completed facts, including flagged refunds/settlements | The ETL classifier relies on payment method/type, not the return invoice prefix. Some return records may be displayed as sales if their flags are not set. |
| Branch Breakdown | Same revenue/collection/credit sums grouped by scope | Inherits the same settlement/refund mismatch as Cashier Performance; hidden when only one branch is present. |
| Sold Products (Inventory) | Units, discounted item revenue, COGS, and gross profit from product aggregates | Product aggregate filters to `is_real_sale = 1`, so returned items are not netted from units/revenue. It is gross sold-product activity, not necessarily net sales after returns. |

## Profit & Loss tab

The P&L tab combines the Sales API and Financial API:

- The banner net profit is calculated in the frontend from the Sales API gross profit, `fr.totalIncome`, and Financial API expenses. `fr.totalIncome` is absent from the warehouse response, so it is treated as zero.
- The monthly chart gets revenue from `agg_sales_daily.gross_sales` (source invoice `total` for real sales), while the Sales Overview revenue uses discounted product revenue plus optional clinic revenue. Those definitions are not directly comparable.
- Monthly chart profit is `gross_sales - COGS - expenses`; it does not include other income.
- Financial report expense totals include both pending and approved vouchers. Cash Drawer expenses include approved cash vouchers only.
- The displayed `Sales − Expenses` subtotal does not include COGS; it should not be read as profit.
- Expense breakdown is limited to the top 10 categories. Its category percentages are calculated against those returned top 10 rows, while the Expenses card total includes all qualifying expenses. If there are more than 10 categories, displayed percentages do not represent each category’s share of the full expense total.

These are different definitions, so the P&L banner, monthly chart, Sales Overview cards, and expense breakdown can disagree even when each individual subtraction is mechanically correct.

## Zakat tab

The current UI calculates Zakat as `max(net profit, 0) × 2.5%`. Its “Nisab” status uses a hard-coded PKR 100,000 net-profit threshold, while the amount is still calculated for any positive profit. The formula does not calculate qualifying assets/liabilities or whether wealth was held through Hawl; the explanatory text itself notes those requirements. Treat this as an illustrative estimate only, not a verified Zakat calculation.

## Classification and time rules to verify

- Warehouse `classifySale` marks refunds only when payment method/type is `REFUND` or `CASH_REFUND`, and settlements only when payment type is `OUTSTANDING_SETTLEMENT`. It does not inspect `RET-%` invoice numbers. The aggregate query separately recognizes `CREDIT_REFUND_SETTLEMENT`, so that type is not classified consistently across ETL and aggregation.
- Aggregate `product_sales` uses the refund row’s raw `product_total`; its sign must be checked against actual return rows before concluding whether it offsets revenue or increases it.
- The warehouse’s date-key helper uses `Asia/Karachi`, but date derivation paths differ: shift session dates use source `actual_start_time`, while UTC boundaries are converted with `SYSTEM`. Sales window predicates also contain a UTC assumption. Confirm actual DB/session timezone settings and rows around Pakistan midnight before trusting date boundaries.
- Report responses use an in-process cache (default TTL 30 seconds). A short-lived stale value is expected, but it cannot explain a persistent accounting mismatch.

## Checks required before changing calculations

1. Capture the exact `/api/reports/sales`, `/api/reports/shifts`, and `/api/reports/financial` responses for the same dates, branch, and cashier as the displayed report.
2. Export the source rows behind the sample sessions: sales/refunds/settlements with IDs, invoice numbers, `payment_method`, `payment_type`, status, total, payment amount, credit amount, timestamps, scope, user, and shift ID; plus expenses, cash movements, and shift start/end records.
3. Reconcile each session independently using actual cash tender amounts, then sum sessions. Do not compare a period total to a single live drawer.
4. Test records for cash, card, mobile, fully credited, partial cash/card, cash/card settlement, cash/card refund, exchange, void, and `RET-%` return. Verify totals and counts in fact tables, aggregates, all overview cards, and recent transactions.
5. Verify the finance definition of revenue (gross invoice total vs net-of-discount product/clinic revenue), outstanding balance after recoveries, treatment of pending vouchers, and whether clinic services have costs.
6. Verify warehouse incremental ETL refreshes closed shift sessions and updated sales/vouchers, then compare fresh facts with the OLTP source.
7. Test date presets and custom dates around midnight in `Asia/Karachi`, plus the Shift Start/End controls, branch filter, and cashier filter.
8. Reconcile the Zakat presentation with the business/accounting requirements before treating the amount as a payable.

**No report calculations were changed as part of this review.** The frontend now avoids displaying incomplete cash reconciliation as a complete amount. The findings above describe current source behavior; production correctness remains unproven until the checks are run against live data.
