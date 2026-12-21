{{
  config(
    materialized = 'partitioned_table',
    schema = 'xfm_sales',
    partition_by = {
      "field": "order_date",
      "data_type": "date",
      "granularity": "day"
    },
    partitions = pg_date_partitions('ds_start_date', 'ds_end_date')
  )
}}

WITH{#

-- order_status IN (0, 3, 6, 7)

#} product_renewal_mapping AS (
  {{ core__product_renewal_mapping() }}
),{#

#} rocket_settlement AS (
  SELECT
      order_id
    , option_id
    , vendor_id
    , (CASE MAX(settlement_type) FILTER (WHERE settlement_type IN (0, 1))
        WHEN 1 THEN 3
        WHEN 0 THEN 0
        ELSE 7
      END) AS order_status
    , SUM(order_quantity) AS order_quantity
    , MAX(payment_dt::date) AS order_date
  FROM {{ source('coupang_rfm', 'settlement') }}
  WHERE payment_dt >= {{ pg_batch_start_date() }}::timestamp without time zone
    AND payment_dt < ({{ pg_batch_end_date() }} + 1)::timestamp without time zone
  GROUP BY vendor_id, order_id, option_id
),{#

#} rocket_order AS (
  SELECT
      order_id
    , option_id
    , vendor_id
    , SUM(order_quantity) AS order_quantity
    , MAX(payment_dt::date) AS order_date
  FROM {{ source('coupang_rfm', 'order') }}
  WHERE payment_dt >= {{ pg_batch_start_date() }}::timestamp without time zone
    AND payment_dt < ({{ pg_batch_end_date() }} + 1)::timestamp without time zone
  GROUP BY vendor_id, order_id, option_id
),{#

#} order_detail AS (
  SELECT
      COALESCE(stl.order_id, ord.order_id) AS order_id
    , COALESCE(stl.vendor_id, ord.vendor_id) AS vendor_id
    , COALESCE(
          rel.bundle_product_ids
        , vdr.bundle_brand_ids
        , '200000'
      ) AS bundle_product_ids
    , (CASE
        WHEN (stl.order_status = 7) AND (ord.order_date IS NULL) THEN 7
        ELSE COALESCE(NULLIF(stl.order_status, 7), 0)
      END) AS order_status
    , COALESCE(stl.order_quantity, ord.order_quantity, 0) AS order_quantity
    , COALESCE(stl.order_date, ord.order_date) AS order_date
  FROM rocket_settlement AS stl
  FULL OUTER JOIN rocket_order AS ord
    USING (vendor_id, order_id, option_id)
  -- Resolve bundle_product_ids
  LEFT JOIN {{ ref('relation__cpg_itm_to_sbn_ids') }} AS rel
    ON COALESCE(stl.option_id, ord.option_id) = rel.option_id
  LEFT JOIN {{ source('coupang', 'vendor') }} AS vdr
    ON COALESCE(stl.vendor_id, ord.vendor_id) = vdr.vendor_id
),{#

#} exploded_product_order AS (
  SELECT
      ord.order_id
    , ord.vendor_id
    , COALESCE(
          renewal.product_id_old
        , (string_to_array(bundle_product, ':'))[1]
      ) AS product_id
    , (CASE
        WHEN split_part(bundle_product, ':', 2) ~ '^[0-9]+$'
          THEN split_part(bundle_product, ':', 2)::integer
        ELSE 1
      END) AS product_quantity
    , (CASE
        WHEN (ord.order_status = 0) AND (LEFT(bundle_product, 1) = '9') THEN 6
        ELSE ord.order_status
      END) AS order_status
    , ord.order_quantity
    , ord.order_date
  FROM order_detail AS ord
  CROSS JOIN LATERAL unnest(string_to_array(ord.bundle_product_ids, ',')) AS t(bundle_product)
  LEFT JOIN product_renewal_mapping AS renewal
    ON (string_to_array(bundle_product, ':'))[1] = renewal.product_id_new
      AND ord.order_date < renewal.renewal_date
),{#

#} order_count AS (
  SELECT
      order_id
    , vendor_id
    , product_id
    , product_quantity
    , order_status
    , SUM(order_quantity) AS order_quantity
    , order_date
  FROM exploded_product_order
  GROUP BY order_id, order_date, vendor_id, product_id, product_quantity, order_status
){#

#} SELECT * FROM order_count
