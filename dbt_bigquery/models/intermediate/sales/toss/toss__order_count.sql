{{
  config(
    materialized = 'incremental',
    schema = 'xfm_sales',
    incremental_strategy = 'insert_overwrite',
    partition_by = {
      "field": "order_date",
      "data_type": "date",
      "granularity": "day"
    },
    partitions = bq_date_partitions('ds_start_date', 'ds_end_date'),
    require_partition_filter = true
  )
}}

WITH

product_renewal_mapping AS (
  {{ core__product_renewal_mapping() }}
),

settlement AS (
  SELECT
      merchant_id
    , order_product_id
    , SUM(order_quantity) as order_quantity
  FROM {{ source('toss', 'settlement') }}
  WHERE payment_dt >= DATETIME('{{ var("ds_start_date") }}')
    AND payment_dt < DATETIME(DATE_ADD(DATE('{{ var("ds_end_date") }}'), INTERVAL 1 DAY))
  GROUP BY merchant_id, order_product_id
),

order_detail AS (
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
    , DATE(ord.order_dt) AS order_date
  FROM {{ source('toss', 'order') }} AS ord
  LEFT JOIN settlement AS stl
    ON (ord.merchant_id = stl.merchant_id)
      AND (ord.order_product_id = stl.order_product_id)
  LEFT JOIN {{ ref('relation__tos_itm_to_sbn_ids') }} AS rel
    ON ord.item_id = rel.item_id
  LEFT JOIN {{ source('toss', 'merchant') }} AS mer
    ON ord.merchant_id = mer.merchant_id
  WHERE ord.order_dt >= DATETIME('{{ var("ds_start_date") }}')
    AND ord.order_dt < DATETIME(DATE_ADD(DATE('{{ var("ds_end_date") }}'), INTERVAL 1 DAY))
),

exploded_product_order AS (
  SELECT
      ord.order_id
    , ord.order_product_id
    , ord.merchant_id
    , COALESCE(
          renewal.product_id_old
        , SPLIT(bundle_product, ':')[SAFE_OFFSET(0)]
      ) AS product_id
    , COALESCE(
          SAFE_CAST(SPLIT(bundle_product, ':')[SAFE_OFFSET(1)] AS INT64)
        , 1
      ) AS product_quantity
    , ord.delivery_type
    , (CASE
        WHEN (ord.order_status = 0) AND (LEFT(bundle_product, 1) = '9') THEN 6
        ELSE ord.order_status
      END) AS order_status
    , ord.order_quantity
    , ord.order_date
  FROM order_detail AS ord
  CROSS JOIN UNNEST(SPLIT(ord.bundle_product_ids, ',')) AS bundle_product
  LEFT JOIN product_renewal_mapping AS renewal
    ON SPLIT(bundle_product, ':')[SAFE_OFFSET(0)] = renewal.product_id_new
      AND ord.order_date < renewal.renewal_date
),

order_count AS (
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
)

SELECT * FROM order_count
