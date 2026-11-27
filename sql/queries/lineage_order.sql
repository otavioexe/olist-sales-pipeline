-- F4 investigation: everything the pipeline knows about ONE order, traced back to its source.
-- Usage (psql):  \set order_id '''<order id>'''  then run with %(order_id)s replaced, or call it
-- from Python with {"order_id": ...}. One row per silver/quarantine row of the order:
--   layer | entity | business_key | detail | source_file | row_number | landing_path
WITH silver_rows AS (
    SELECT 'orders' AS entity, _business_key, _source_hash, _delivery_id, _last_changed_run,
           _is_deleted, 'status=' || order_status AS detail
    FROM silver.orders WHERE order_id = %(order_id)s
    UNION ALL
    SELECT 'order_items', _business_key, _source_hash, _delivery_id, _last_changed_run,
           _is_deleted, 'price=' || price || ' freight=' || freight_value
    FROM silver.order_items WHERE order_id = %(order_id)s
    UNION ALL
    SELECT 'order_payments', _business_key, _source_hash, _delivery_id, _last_changed_run,
           _is_deleted, payment_type || ' value=' || payment_value
    FROM silver.order_payments WHERE order_id = %(order_id)s
),
bronze_rows AS (   -- the exact source row (same delivery + same content hash)
    SELECT 'orders' AS entity, _delivery_id, _source_hash, _source_file, _row_number FROM bronze.orders
    UNION ALL SELECT 'order_items', _delivery_id, _source_hash, _source_file, _row_number FROM bronze.order_items
    UNION ALL SELECT 'order_payments', _delivery_id, _source_hash, _source_file, _row_number FROM bronze.order_payments
)
SELECT 'silver' AS layer, s.entity, s._business_key AS business_key,
       s.detail || CASE WHEN s._is_deleted THEN ' (soft-deleted)' ELSE '' END
                || ' | last changed by run ' || s._last_changed_run AS detail,
       b._source_file AS source_file, b._row_number AS row_number, d.landing_path
FROM silver_rows s
LEFT JOIN bronze_rows b
       ON b.entity = s.entity AND b._delivery_id = s._delivery_id AND b._source_hash = s._source_hash
LEFT JOIN meta.deliveries d ON d.delivery_id = s._delivery_id
UNION ALL
SELECT 'quarantine', q.entity, q.business_key,
       q.rule || ': ' || q.reason || ' | raw=' || q.payload::text
              || CASE WHEN q.is_active THEN '' ELSE ' (resolved)' END,
       q.source_file, q.row_number, d.landing_path
FROM quality.quarantine q
LEFT JOIN meta.deliveries d ON d.delivery_id = q.delivery_id
WHERE q.order_ref = %(order_id)s
ORDER BY 1 DESC, 2, 3;
