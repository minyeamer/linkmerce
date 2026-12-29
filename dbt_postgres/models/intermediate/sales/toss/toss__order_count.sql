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

#} product_renewal_mapping AS (
  {{ core__product_renewal_mapping() }}
),{#

#} settlement AS (
  SELECT
      merchant_id
    , order_product_id
    , SUM(order_quantity) AS order_quantity
  FROM {{ source('toss', 'settlement') }}
  WHERE payment_dt >= {{ pg_batch_start_date() }}::timestamp without time zone
    AND payment_dt < ({{ pg_batch_end_date() }} + 1)::timestamp without time zone
  GROUP BY merchant_id, order_product_id
),{#

#} order_detail AS (
  SELECT
      ord.order_id
    , ord.order_product_id
    , ord.merchant_id
    , COALESCE(
          rel.bundle_product_ids
        , mer.bundle_brand_ids
        , '200000'
      ) AS bundle_product_ids
    , COALESCE(ord.delivery_type, 0) AS delivery_type
    , (CASE ord.order_status_type
        WHEN 1 THEN 3
        WHEN 3 THEN 1
        ELSE COALESCE(ord.order_status_type, 0)
      END) AS order_status
    , COALESCE(stl.order_quantity, ord.order_quantity, 0) AS order_quantity
    , ord.order_dt::date AS order_date
  FROM {{ source('toss', 'order') }} AS ord
  LEFT JOIN settlement AS stl
    ON (ord.merchant_id = stl.merchant_id)
      AND (ord.order_product_id = stl.order_product_id)
  LEFT JOIN {{ ref('relation__tos_itm_to_sbn_ids') }} AS rel
    ON ord.item_id = rel.item_id
  LEFT JOIN {{ source('toss', 'merchant') }} AS mer
    ON ord.merchant_id = mer.merchant_id
  WHERE ord.order_dt >= {{ pg_batch_start_date() }}::timestamp without time zone
    AND ord.order_dt < ({{ pg_batch_end_date() }} + 1)::timestamp without time zone
),{#

#} exploded_product_order AS (
  SELECT
      ord.order_id
    , ord.order_product_id
    , ord.merchant_id
    , COALESCE(
          renewal.product_id_old
        , split_part(bundle_product, ':', 1)
      ) AS product_id
    , (CASE
        WHEN split_part(bundle_product, ':', 2) ~ '^[0-9]+$'
          THEN split_part(bundle_product, ':', 2)::integer
        ELSE 1
      END) AS product_quantity
    , ord.delivery_type
    , (CASE
        WHEN (ord.order_status = 0) AND (LEFT(bundle_product, 1) = '9') THEN 6
        ELSE ord.order_status
      END) AS order_status
    , ord.order_quantity
    , ord.order_date
  FROM order_detail AS ord
  CROSS JOIN LATERAL unnest(string_to_array(ord.bundle_product_ids, ',')) AS t(bundle_product)
  LEFT JOIN product_renewal_mapping AS renewal
    ON split_part(bundle_product, ':', 1) = renewal.product_id_new
      AND ord.order_date < renewal.renewal_date
),{#

#} order_count AS (
  SELECT
      order_id
    , order_product_id
    , merchant_id
    , product_id
    , product_quantity
    , delivery_type
    , order_status
    , SUM(order_quantity) AS order_quantity
    , order_date
  FROM exploded_product_order
  GROUP BY
    order_id, order_product_id, order_date, merchant_id,
    product_id, product_quantity, delivery_type, order_status
){#

#} SELECT * FROM order_count
