# Sales Report — OLTP vs OLAP Reconciliation Diagnosis

**Date:** 2026-12-04
**Scope:** Why `/api/reports/sales` (warehouse/OLAP) does not tie out to the same sales viewed in OLTP.
**Status:** Diagnosis only. No code changed.

---

## How the two sides are wired today

The sales report is **not** computed from OLTP at all. `backend/petzoneSoftware-backend/routes/reports.js` proxies `/sales`, `/clinic`, `/inventory`, `/ledger` and `/financial` straight to the warehouse service, with a deliberate comment that there is no legacy fallback.

So when someone says "OLTP and OLAP don't match for sales", what they are actually comparing is:

- **OLAP** — `agg_sales_daily`, built by `aggregateService.js` from `fact_sales`, which is loaded by `factSyncService.js`.
- **OLTP** — whatever screen they are eyeballing: Sales History, the POS receipt totals, or the shift closing summary in `shiftController.endShift`.

The shift-session endpoint is the one exception: `/api/reports/shifts` is served from **OLTP** (`shiftController.getShiftSessionsReport`), not the warehouse, even though the warehouse also implements a version. That means the Cash Drawer tab and the Sales Overview tab are reading from two different systems by design.

---

## Root causes, ranked by how much they can move a number

### 1. Revenue is discount-adjusted in OLAP, gross in OLTP — the headline divergence

This is the biggest single source of "the sales report is lower than the POS".

In `aggregateService.js`, `SALES_DAILY_SQL` computes product revenue as:

```sql
SUM(CASE WHEN t.is_real_sale = 1 AND t.product_total > 0
         THEN t.product_total - (CASE WHEN t.subtotal > 0
                                      THEN t.discount * t.product_total / t.subtotal
                                      ELSE 0 END)
         WHEN t.is_refund = 1 THEN t.product_total
         ELSE 0 END)
```

Product revenue is **net of a pro-rated discount**. But `gross_sales` in the same table is `SUM(t.total)` — gross. And every OLTP query (`shiftController` closing summary, `warehouseSalesAnalyticsController`, `Sale.js` list queries) sums `s.total`.

So `product_sales` and `gross_sales` in the *same aggregate row* are different measures, and `getSalesReports` returns `totalRevenue = SUM(a.product_sales)` while the P&L tab reads `SUM(a.gross_sales)`. Two tabs, two definitions, both from OLAP. Any discount at all makes them disagree, and both disagree with OLTP.

Worse, the discount is pro-rated by `discount * product_total / subtotal`. That is only arithmetically sound if `discount` is a bill-level amount and `subtotal` is the pre-discount line total. If a sale has line-level discounts already baked into `sale_items.total`, this double-counts the discount.

### 2. Refunds are added to revenue instead of subtracted

In the same `SALES_DAILY_SQL`:

```sql
WHEN t.is_refund = 1 THEN t.product_total
```

A refund contributes a **positive** `product_total`. Then `getSalesReports` computes `grossProfit = totalRevenue - totalCost` where `totalCost = SUM(a.cogs)` and `cogs` is summed for `is_real_sale = 1 OR is_refund = 1`. So a refund inflates revenue *and* inflates COGS, and the net effect on gross profit depends on whether the refund row's `product_total` and `cogs` carry the right sign.

The review doc flagged this as "sign must be checked". Checking it: the ETL never negates anything for refunds. `syncSales` writes `productTotal = split.product` — the raw sum of `sale_items.total` for that sale. Whether that is negative depends entirely on how `salesReturnsController` writes the return lines, and the return path writes through `SalesReturn.create` → `sales_returns`, with the mirrored `sales` row inserted separately. There is no guarantee the mirrored sale's item totals are negative.

Net: refunds are at best neutral and at worst add revenue. OLTP's shift summary explicitly excludes them (`s.invoice_no NOT LIKE 'RET-%'`). This alone explains a report that is *higher* than the POS.

### 3. `BILTY_CHARGE` and `CREDIT_REFUND_SETTLEMENT` are counted as real sales in OLAP

`classifySale` in `factSyncService.js` only recognises two things:

```js
const isRefund = pm === 'CASH_REFUND' || pm === 'REFUND' || pt === 'CASH_REFUND' || pt === 'REFUND';
const isSettlement = pt === 'OUTSTANDING_SETTLEMENT';
return { isRefund, isSettlement, isReal: !isRefund && !isSettlement };
```

Every OLTP report excludes a wider set:

```sql
(s.payment_type IS NULL OR s.payment_type NOT IN
  ('REFUND','OUTSTANDING_SETTLEMENT','CASH_REFUND','CREDIT_REFUND_SETTLEMENT','BILTY_CHARGE'))
```

(`warehouseSalesController.js:964`, `warehouseSalesAnalyticsController.js:42`, `reportsController.js:34`)

So in the warehouse, `BILTY_CHARGE` rows and `CREDIT_REFUND_SETTLEMENT` rows are `is_real_sale = 1`. They land in `product_sales`, in `sale_count`, in `transaction_count`, in the cashier breakdown, and in gross profit. In OLTP they are excluded from sales entirely. **Every one of these rows is a pure overcount in OLAP.**

`CREDIT_REFUND_SETTLEMENT` is doubly wrong: `aggregateService` groups it as `'SETTLEMENT'` in the payment_group CASE, but `fact_sales.is_settlement` is 0, so `settlement_amount` is never populated for it — it only shows up in the revenue sums it should not be in.

### 4. `RET-%` returns are invisible to the classifier

`classifySale` never looks at `invoice_no`. OLTP filters on `s.invoice_no NOT LIKE 'RET-%'` in essentially every report query. A return that is recorded as a `RET-` invoice without `payment_type = 'REFUND'` is therefore treated as a normal sale by the warehouse and counted as revenue. `reportsController.js:36` and `shiftController.js:498` both rely on the prefix; the ETL does not.

### 5. Partial payments are bucketed, not split

`payment_group` in `SALES_DAILY_SQL` collapses anything with both `credit_amount > 0` and `payment_amount > 0` into `'PARTIAL'`. `getSalesReports` then reports `cashSalesAmount` as `SUM(product_sales) WHERE payment_group = 'CASH'`. A partial cash bill contributes nothing to Cash Sales. The cash it actually collected is only visible via `partialCollected`.

OLTP's shift summary instead sums `s.payment_amount` per real `payment_method`, so a partial cash bill *does* appear in `cash_sales`. Cash figures will not match, and Cash Sales + Card Sales + Credit Sales will not add up to total revenue in OLAP.

### 6. Incremental ETL does not refresh closed shift sessions

`syncShiftSessions` passes `tsColumns: []` to `buildPredicate`, so in incremental mode it falls back to:

```js
conditions.push(`${alias}.${idColumn} > ?`);
params.push(Number(highWaterId) || 0);
```

Pure ID watermark. A session that was `ACTIVE` when first synced, and later got `final_cash` and `status = 'ENDED'`, is **never re-read** by incremental runs. Only the daily 7-day reconcile window (`DW_RECONCILE_DAYS=7`) or a manual backfill fixes it.

`fact_sales` has the same class of problem, but milder: it does pass `['updated_at','created_at']`, so updates are caught — provided the OLTP row's `updated_at` actually moves. Sales written through `resolveSaleTimestamps` set `updated_at` to a literal Pakistan-time string at insert, and many update paths use `NOW()` (server timezone). Mixing those two into one comparison against a UTC watermark is fragile.

Also note the predicate is `id > ? OR ts >= ?` — an OR, not an AND. Because of the `OVERLAP_MS` back-off this mostly self-heals, but it means the "incremental" scan re-reads a 10-minute slice of every run, which is why aggregate rebuilds touch more date partitions than strictly necessary.

### 7. Shift session date keys are derived from raw source time

`syncShiftSessions` selects `DATE_FORMAT(ss.actual_start_time, '%Y%m%d')` with **no** timezone conversion, while `fact_sales` derives its date key through `saleBusinessDate` → `toDateKey` → `Intl` in `Asia/Karachi`. The same session can therefore land on a different `date_key` than the sales inside it, and a session near midnight PKT can be filed on the wrong day. The UTC boundary columns (`actual_start_utc`) *are* converted, so the intra-session sale attribution is right while the session's own date partition is not.

### 8. Expense definitions differ between the two tabs

`agg_expense_monthly` and the financial report both include `status IN ('APPROVED','PENDING')`. The Cash Drawer (OLTP shift summary) counts `APPROVED` + `payment_method = 'CASH'` only. So Expenses on the Sales tab, Expenses on P&L, and Cash Expenses in the drawer are three different numbers by construction.

### 9. `stillOutstanding` is gross, never netted

`totalOutstanding: totalCreditGiven` — the original credit amount on sales in the period. Settlements are reported separately as `outstandingSettled` but never subtracted. A customer who paid off their credit last week still shows the full original amount as outstanding. This is a definition bug, not an arithmetic one, but it reads as "the report is wrong" to anyone reconciling against the customer ledger.

### 10. Avg Ticket divides by a filtered count

```js
averageTicket: totalSales > credit_count ? (totalRevenue - fully_credit) / (totalSales - credit_count) : 0
```

`totalSales` here is `SUM(transaction_count)`, which counts rows where `is_real_sale = 1 AND product_total > 0` — i.e. **product** transactions only. Clinic-only invoices are excluded from the denominator but their revenue is included in `totalRevenue` when the clinic toggle is on. The average ticket is therefore inflated whenever clinic revenue is included.

---

## Things that are *not* the problem (so you don't chase them)

- **Date filter parameter names.** `buildContext` accepts `startDate`/`endDate`, `dateFrom`/`dateTo`, `from`/`to`, plus `shift_start`/`shift_end`. The frontend sends `startDate`/`endDate`. These are wired correctly.
- **Report cache.** 30-second in-process TTL, cleared on every ETL run (`reportCache.clear()` in `etlOrchestrator`). It cannot cause a persistent mismatch.
- **Scope/branch resolution.** `map_scope_alias` handles both numeric IDs and names. CASHIER and WAREHOUSE_KEEPER scoping resolves correctly.
- **The `/api/reports/shifts` route.** It goes to OLTP on purpose. The warehouse's `getShiftSessionsReport` exists but is unreachable from the POS backend — which is why the Cash Drawer tab is the one place that *does* reconcile with the POS.

---

## The one query that will confirm or kill #1–#5

Run this against OLTP for a day where the report is known to be wrong, then compare to the same day in `agg_sales_daily`:

```sql
SELECT
  COUNT(*) AS rows_all,
  SUM(s.total) AS gross_all,
  SUM(CASE WHEN (s.payment_type IS NULL OR s.payment_type NOT IN
        ('REFUND','OUTSTANDING_SETTLEMENT','CASH_REFUND','CREDIT_REFUND_SETTLEMENT','BILTY_CHARGE'))
       AND (s.payment_method IS NULL OR s.payment_method NOT IN ('REFUND','CASH_REFUND'))
       AND s.invoice_no NOT LIKE 'RET-%'
      THEN s.total ELSE 0 END) AS gross_oltp_definition,
  SUM(CASE WHEN s.payment_type IN ('BILTY_CHARGE','CREDIT_REFUND_SETTLEMENT')
      THEN s.total ELSE 0 END) AS leaked_into_olap,
  SUM(CASE WHEN s.invoice_no LIKE 'RET-%' THEN s.total ELSE 0 END) AS ret_prefix_rows,
  SUM(s.discount) AS total_discount
FROM sales s
WHERE s.status = 'COMPLETED' AND s.deleted_at IS NULL
  AND DATE(CONVERT_TZ(s.created_at, 'SYSTEM', '+05:00')) = '2026-12-01';
```

Then in the warehouse:

```sql
SELECT SUM(gross_sales) AS gross_sales, SUM(product_sales) AS product_sales,
       SUM(clinic_sales) AS clinic_sales, SUM(transaction_count) AS txns,
       SUM(refund_amount) AS refunds, SUM(settlement_amount) AS settlements
FROM agg_sales_daily WHERE date_key = 20261201;
```

If `gross_all` ≈ `gross_sales` but `gross_oltp_definition` is lower by roughly `leaked_into_olap`, that confirms #3 and #4. If `gross_sales` ≈ `gross_all` but the report card shows `product_sales`, that confirms #1 is the visible gap. If `refunds` is positive and revenue did not come down, that confirms #2.

---

## Suggested fix order, if you decide to change code

1. Make `classifySale` match the OLTP exclusion list (`BILTY_CHARGE`, `CREDIT_REFUND_SETTLEMENT`, `RET-%` prefix). This is a one-function change with the widest blast radius.
2. Give refunds an explicit sign at ETL time rather than hoping the source rows are negative.
3. Pick **one** revenue definition and use it in both the Sales tab and the P&L tab. Right now `product_sales` and `gross_sales` are two answers to the same question.
4. Add `updated_at` to `syncShiftSessions`' timestamp columns so closed sessions actually refresh.
5. Convert `ss.actual_start_time` to the report timezone before deriving the session `date_key`.
6. Split partial payments by actual tender, or stop presenting Cash Sales as if it were total cash collected.
