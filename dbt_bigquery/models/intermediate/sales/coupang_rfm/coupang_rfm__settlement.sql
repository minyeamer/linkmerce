{{
  config(
    materialized = 'tvf',
    meta = {
      'params': [
        {'name': 'SALES_START_DATE', 'type': 'date'},
        {'name': 'SALES_END_DATE', 'type': 'date'},
        {'name': 'ORDER_START_DATE', 'type': 'date'},
        {'name': 'ORDER_END_DATE', 'type': 'date'}
      ]
    },
    schema = 'xfm_sales'
  )
}}

WITH

rocket_sales AS (
  SELECT
      vendor_id
    , order_id
    , product_id
    , option_id
    , settlement_type
    , COALESCE(order_quantity, 0) AS order_quantity
    , (COALESCE(unit_price, 0) * COALESCE(order_quantity, 0)
        - COALESCE(coupang_discount, 0)
        - COALESCE(seller_discount, 0)
      ) AS payment_amount
    , COALESCE(settlement_amount, 0) AS settlement_amount
    , sales_date
  FROM {{ source('coupang_rfm', 'sales') }}
  WHERE sales_date BETWEEN ORDER_START_DATE AND ORDER_END_DATE
),

rocket_shipping AS (
  SELECT
      vendor_id
    , order_id
    , product_id
    , option_id
    , settlement_type
    , (COALESCE(warehousing_fee, 0)
        - COALESCE(discount_amount, 0)
        + COALESCE(extra_fee, 0)
      ) AS delivery_fee
    , sales_date
    , MAX(sales_date) OVER (PARTITION BY vendor_id, order_id, option_id) AS max_sales_date
  FROM {{ source('coupang_rfm', 'shipping') }}
  WHERE sales_date BETWEEN ORDER_START_DATE AND ORDER_END_DATE
),

rocket_sales_shipping AS (
  SELECT
      *
    , MIN(sales_date) OVER (PARTITION BY vendor_id, order_id, option_id) AS min_sales_date
    , MAX(sales_date) OVER (PARTITION BY vendor_id, order_id, option_id) AS max_sales_date
  FROM (
    SELECT
        COALESCE(sales.vendor_id, shipping.vendor_id) AS vendor_id
      , COALESCE(sales.order_id, shipping.order_id) AS order_id
      , COALESCE(sales.product_id, shipping.product_id) AS product_id
      , COALESCE(sales.option_id, shipping.option_id) AS option_id
      , COALESCE(sales.settlement_type, shipping.settlement_type) AS settlement_type
      , sales.order_quantity
      , sales.payment_amount
      , sales.settlement_amount
      , shipping.delivery_fee
      , COALESCE(sales.sales_date, shipping.sales_date) AS sales_date
    FROM rocket_sales AS sales
    FULL OUTER JOIN rocket_shipping AS shipping
      USING (vendor_id, order_id, option_id, settlement_type)
  ) AS t_
),

rocket_order AS (
  SELECT
      vendor_id
    , order_id
    , option_id
    , payment_dt
  FROM {{ source('coupang_rfm', 'order') }}
  WHERE payment_dt >= DATETIME(ORDER_START_DATE)
    AND payment_dt < DATETIME(DATE_ADD(ORDER_END_DATE, INTERVAL 1 DAY))
),

rocket_settlement AS (
  SELECT
      stl.vendor_id
    , stl.order_id
    , stl.product_id
    , stl.option_id
    , stl.settlement_type
    , stl.order_quantity
    , stl.payment_amount
    , stl.settlement_amount
    , stl.delivery_fee
    , COALESCE(ord.payment_dt, DATETIME(stl.min_sales_date)) AS payment_dt
    , stl.sales_date
    , (ord.payment_dt IS NOT NULL) AS has_matched_order
  FROM rocket_sales_shipping AS stl
  LEFT JOIN rocket_order AS ord
    ON stl.vendor_id = ord.vendor_id
      AND stl.order_id = ord.order_id
      AND stl.option_id = ord.option_id
  WHERE stl.max_sales_date BETWEEN SALES_START_DATE AND SALES_END_DATE
),

mismatched_settlement AS (
  SELECT
      this.vendor_id
    , this.order_id
    , this.option_id
    , this.settlement_type
    , ARRAY_AGG(DISTINCT this.payment_dt ORDER BY this.payment_dt) AS payment_dt_array
  FROM {{ source('coupang_rfm', 'settlement') }} AS this
  WHERE this.payment_dt >= DATETIME(ORDER_START_DATE)
    AND this.payment_dt < DATETIME(DATE_ADD(ORDER_END_DATE, INTERVAL 1 DAY))
    AND EXISTS (
      SELECT 1
      FROM rocket_settlement AS src
      WHERE src.vendor_id = this.vendor_id
        AND src.order_id = this.order_id
        AND src.option_id = this.option_id
        AND src.settlement_type = this.settlement_type
    )
    AND NOT EXISTS (
      SELECT 1
      FROM rocket_settlement AS src
      WHERE src.vendor_id = this.vendor_id
        AND src.order_id = this.order_id
        AND src.option_id = this.option_id
        AND src.settlement_type = this.settlement_type
        AND src.payment_dt = this.payment_dt
    )
  GROUP BY this.vendor_id, this.order_id, this.option_id, this.settlement_type
),

verified_settlement AS (
  SELECT
      src.*
    , mis.payment_dt_array AS mismatched_partitions
  FROM rocket_settlement AS src
  LEFT JOIN mismatched_settlement AS mis
    ON src.vendor_id = mis.vendor_id
      AND src.order_id = mis.order_id
      AND src.option_id = mis.option_id
      AND src.settlement_type = mis.settlement_type
)

SELECT * FROM verified_settlement
