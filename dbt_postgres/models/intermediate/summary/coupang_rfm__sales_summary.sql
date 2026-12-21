{{
  config(
    materialized = 'partitioned_table',
    schema = 'xfm_summary',
    partition_by = {
      "field": "order_date",
      "data_type": "date",
      "granularity": "day"
    },
    partitions = pg_date_partitions('ds_start_date', 'ds_end_date')
  )
}}

SELECT
    vendor_id
  , SUM(COALESCE(order_quantity, 0) * COALESCE(unit_price, 0)) AS payment_amount
  , MAX(payment_dt) AS last_order_dt
  , payment_dt::date AS order_date
FROM {{ source('coupang_rfm', 'order') }}
WHERE payment_dt >= {{ pg_batch_start_date() }}::timestamp without time zone
  AND payment_dt < ({{ pg_batch_end_date() }} + 1)::timestamp without time zone
GROUP BY payment_dt::date, vendor_id
