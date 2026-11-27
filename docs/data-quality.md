# Data quality — issues found and how they are treated

Measured on the Kaggle snapshot (files dated 2021-10-01; purchases 2016-09-04 → 2018-10-17) with
`make profile` (`scripts/profile_olist.py`). Every number below is reproducible from that script or from
the pipeline's own tables (`quality.check_results`, `quality.quarantine`, `gold.payment_reconciliation`).

## Volumes

| Entity | Rows | NULL key | Exact duplicate rows | Duplicate keys |
|---|---:|---:|---:|---:|
| customers | 99,441 | 0 | 0 | 0 |
| products | 32,951 | 0 | 0 | 0 |
| orders | 99,441 | 0 | 0 | 0 |
| order_items | 112,650 | 0 | 0 | 0 |
| order_payments | 103,886 | 0 | 0 | 0 |

The snapshot is structurally clean: no row fails a `quarantine` rule, so **active quarantine is 0** on the real data.
The quarantine path is still exercised by the tests (negative prices, unparseable money, orphans, bad keys, …),
because the next delivery is not guaranteed to be this clean.

## Issues found in the real data

| # | Issue | Rows | Treatment | Where |
|---|---|---:|---|---|
| 1 | **Repeated item rows are extra units** of the same product (Olist has no `quantity` column) | 10,225 | Kept. Silver grain is `(order_id, order_item_id)`, and dedup only removes *exact* duplicate rows (same source hash). Deduplicating on content would delete R$ 847,719.70 of price (R$ 1.04M with freight; R$ 822,074.67 of delivered sales in Q1). | `silver.order_items` PK, `quality/engine.py` |
| 2 | Orders **with payments but no items** (mostly `unavailable` 603 and `canceled` 164) | 775 | Not quarantined. Q3 reports them as `no_items`. They are excluded from Q1/Q2 (none is `delivered`). | Q3 |
| 3 | Order **without any payment** (`bfbd0f9b…`, status `delivered`) | 1 | Not quarantined. Q3 reports it as `no_payment`. It counts in Q1/Q2, because sales are defined on items. | Q3 |
| 4 | Total paid differs from items + freight by **more than R$ 0.01** | 303 | Reported as `amount_mismatch`. 264 are overpayments, and 249 of those (94%) were paid in installments, against 51.5% of all orders. That fits installment interest included in `payment_value` (see README, decision 2). | Q3 |
| 5 | Products **without category** (their name/description/photo fields are empty too) | 610 | Kept. Category conformed to `unknown` and ranked like any other category in Q2 (warn `missing_category`). | silver.products, Q2 |
| 6 | `delivered` orders without `order_delivered_customer_date` | 8 | Kept (warn). Q1 uses the purchase date as the challenge requires, so the delivery date is not needed. | warn rule |
| 7 | `payment_type = 'not_defined'` (all with value 0.00) | 3 | Kept (warn). If one of them unbalances an order, Q3 shows it. | warn rule |
| 8 | `payment_installments = 0` | 2 | Kept (warn). | warn rule |
| 9 | Payments with `payment_value = 0` | 9 | Kept (vouchers/not_defined). They do not change totals. | — |
| 10 | Empty optional order timestamps: approved 160, carrier 1,783, customer delivery 2,965 | — | Stored as NULL. They are not used by the answers. | silver.orders |
| 11 | Products with empty dimensions/weight | 2 | Stored as NULL. | silver.products |
| 12 | Misspelled source columns `product_name_lenght`, `product_description_lenght` | — | Read with the source names and renamed to `*_length` in silver. | `silver.py` |
| 13 | Repeat buyers: 2,997 `customer_unique_id`s have more than one `customer_id` (3,345 extra ids) | 3,345 | No action. State is taken from the order's `customer_id`, which is unique per order. Deduplicating customers on `customer_unique_id` would break that join. | Q1 |

Checks that found **nothing** in this snapshot (still enforced): unparseable/negative money, money with more
than 2 decimals, unparseable purchase timestamps, orphan items/payments, items with unknown product, orders
with unknown customer, NULL or conflicting keys, non-integer product attributes.

## Rule catalog (`src/olist_pipeline/quality/rules.py`)

**Blocking** (the run fails, silver/gold untouched, alert emitted): `files_present`, `readable_file`,
`required_columns` (also a duplicated header name), `non_empty_file`, `mass_delete_guard` (CDC: more than
`MASS_DELETE_THRESHOLD` = 50% of an entity's active rows would be deleted; only checked when the entity has at least
`MASS_DELETE_MIN_ROWS` = 100 active rows, so small test fixtures are not blocked).

**Quarantine** (row held out of silver, recorded with rule, reason, raw payload and excluded amount):
`null_key`, `conflicting_duplicate_key`, `missing_status`, `invalid_purchase_timestamp`, `invalid_item_id`,
`invalid_price`, `invalid_freight`, `negative_price`, `negative_freight`, `invalid_payment_sequential`,
`invalid_payment_value`, `negative_payment_value`, `orphan_row`, `parent_quarantined`.

**Warn** (row kept, counted): `exact_duplicate_row`, `invalid_state`, `missing_category`,
`invalid_numeric_attribute`, `invalid_optional_timestamp`, `unknown_order_status`, `customer_not_found`, `delivered_without_delivery_date`,
`invalid_shipping_limit_date`, `product_not_found`, `more_than_2_decimals`, `invalid_installments`,
`payment_type_not_defined`, `zero_installments`, `cascaded_with_parent` (CDC cascade, not a defect).

### Design rules that protect the answers

* **Reconciliation gaps are findings, never rejects.** Orders without items or payments stay in silver. Quarantining
  them would make Q3 silently wrong.
* **Quarantine never masks Q3.** An order with quarantined rows is always reported, with `quarantined_rows` and the
  excluded money per side (`excluded_paid`, `excluded_items_freight`; NULL when that side has no quarantined row or
  any of its amounts is unparseable). Its reason is `has_quarantined_rows` unless a higher-precedence reason applies:
  an orphan payment for an unknown order has no items, so it is reported as `no_items` (status `(order not found)`).
* **Money never becomes a float.** CSVs are read as text, validated with an ASCII-only, length-bounded regex (so
  nothing that passes can fail the cast later), and cast to `numeric` (no scale) by PostgreSQL. Values with 3 to 10 decimals are kept exactly and flagged, never
  rounded; more than 10 is invalid.
* **Integers must fit their column.** Key and attribute integers are validated against PostgreSQL's `integer` range
  and canonicalised (`"01"` → `1`) before the business key is built, so the duplicate check and the silver primary key
  always agree. Out-of-range keys are quarantined; out-of-range product attributes are stored as NULL (warn).
* **Non-finite amounts are not money.** `NaN`/`Infinity` fail validation and carry no `excluded_amount`.
* **Timestamps are naive.** No timezone conversion, so a purchase at `2018-01-31 23:59:59` stays in January on any machine.
  A leap second (`23:59:60`) is rejected rather than rolled into February.
* **Blank is missing.** Whitespace-only keys and statuses count as missing; a key containing the internal `|`
  separator is rejected too.
