-- Q3 reported one excluded_amount that added quarantined item money (price + freight) to
-- quarantined payment money: a balanced quarantined order (item 100, payment 100) showed 200.
-- Split it per side, so each column is comparable with total_paid / total_items_freight.
ALTER TABLE gold.payment_reconciliation DROP COLUMN excluded_amount;
ALTER TABLE gold.payment_reconciliation
    ADD COLUMN excluded_paid          numeric,  -- quarantined payments of the order
    ADD COLUMN excluded_items_freight numeric;  -- quarantined items (price + freight) of the order
-- Both are NULL when the order has no quarantined row on that side, or when any of them has
-- unparseable money (a partial sum would look complete): quarantined_rows tells which.
