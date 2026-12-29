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

settlement AS (
  SELECT
      merchant_id
    , order_product_id
    , SUM(order_quantity) as order_quantity
    , SUM(order_price) AS order_price
    , SUM(settlement_amount) AS settlement_amount
  FROM {{ source('toss', 'settlement') }}
  WHERE payment_dt >= DATETIME('{{ var("ds_start_date") }}')
    AND payment_dt < DATETIME(DATE_ADD(DATE('{{ var("ds_end_date") }}'), INTERVAL 1 DAY))
  GROUP BY merchant_id, order_product_id
),

order_detail AS (
  SELECT
      DATE(ord.order_dt) AS order_date
    -- Split partitions
    , ord.order_id
    , ord.order_product_id
    , ord.invoice_no
    -- Sales dimensions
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
    -- Sales metrics
    , COALESCE(stl.order_quantity, ord.order_quantity, 0) AS order_quantity
    , COALESCE(stl.order_price, ord.payment_amount, 0) AS payment_amount
    , COALESCE(
          stl.settlement_amount
        , CAST(ROUND(
            COALESCE(ord.payment_amount, 0) * COALESCE(1.0 - mer.commission_rate, 1.0)
          ) AS INTEGER)
        , 0
      ) AS supply_amount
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

{%- set input_dimensions = [
    'order_id'
  , 'order_product_id'
  , 'invoice_no'
  , 'merchant_id'
  , 'delivery_type'
] -%}

{{ explode_product_order(
    input_dimensions = input_dimensions
) }},

{{ split_sales_amounts(
    input_dimensions = input_dimensions,
    order_partitions = ['merchant_id', 'order_product_id']
) }},

{{ split_delivery_fee(
    input_dimensions = input_dimensions,
    delivery_partitions = ['merchant_id', 'order_id', 'invoice_no'],
    cj_invoice_key = 'invoice_no',
    cj_order_key = 'order_id'
) }},

sales_daily AS (
  SELECT
      merchant_id
    , product_id
    , product_quantity
    , delivery_type
    , order_status
    , SUM(order_quantity) AS order_quantity
    , SUM(payment_amount) AS payment_amount
    , SUM(supply_amount) AS supply_amount
    , SUM(supply_cost) AS supply_cost
    , SUM(delivery_fee) AS delivery_fee
    , order_date
  FROM product_order_with_delivery_fee
  GROUP BY order_date, merchant_id, product_id, product_quantity, delivery_type, order_status
)

SELECT * FROM sales_daily
