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

#} delivery_group AS (
  SELECT
      dlv.delivery_group
    , COALESCE(dlv.min_unit, 1) AS min_unit
    , (CASE
        WHEN MAX(dlv.min_unit) OVER (PARTITION BY dlv.delivery_group) = dlv.min_unit THEN 9999
        ELSE LEAD(dlv.min_unit) OVER (PARTITION BY dlv.delivery_group ORDER BY dlv.min_unit)
      END) AS max_unit
    , (COALESCE(dlv.coolant_cost, 0) + COALESCE(dlv.label_cost, 0)
      + COALESCE(dlv.wrap_cost, 0) + COALESCE(dlv.box_cost, 0)) AS extra_cost
  FROM {{ source('core', 'delivery_group') }} AS dlv
),{#

#} ecount_product AS (
  SELECT DISTINCT ON (option_id)
      (string_to_array(option_id, '-'))[1] AS product_id
    , org_price
  FROM {{ source('ecount', 'product') }}
  ORDER BY option_id, expiration_date ASC, product_code DESC
),{#

#} product_delivery_unit AS (
  {{ core__product_delivery_unit() }}
),{#

#} product_renewal_mapping AS (
  {{ core__product_renewal_mapping() }}
),{#

-- Step 1: prepare settlement and order data

#} rocket_settlement AS (
  SELECT
      MAX(payment_dt::date) AS order_date
    , vendor_id
    , order_id
    , option_id
    , (CASE MAX(settlement_type) FILTER (WHERE settlement_type IN (0, 1))
        WHEN 1 THEN 3
        WHEN 0 THEN 0
        ELSE 7
      END) AS order_status
    , SUM(order_quantity) AS order_quantity
    , SUM(payment_amount) AS payment_amount
    , SUM(settlement_amount) AS settlement_amount
    , SUM(delivery_fee) AS delivery_fee
  FROM {{ source('coupang_rfm', 'settlement') }}
  WHERE payment_dt >= {{ pg_batch_start_date() }}::timestamp without time zone
    AND payment_dt < ({{ pg_batch_end_date() }} + 1)::timestamp without time zone
  GROUP BY vendor_id, order_id, option_id
),{#

#} rocket_order AS (
  SELECT
      MAX(payment_dt::date) AS order_date
    , vendor_id
    , order_id
    , option_id
    , SUM(order_quantity) AS order_quantity
    , SUM(COALESCE(order_quantity, 0) * COALESCE(unit_price, 0)) AS payment_amount
  FROM {{ source('coupang_rfm', 'order') }}
  WHERE payment_dt >= {{ pg_batch_start_date() }}::timestamp without time zone
    AND payment_dt < ({{ pg_batch_end_date() }} + 1)::timestamp without time zone
  GROUP BY vendor_id, order_id, option_id
),{#

#} order_detail AS (
  SELECT
      COALESCE(stl.order_date, ord.order_date) AS order_date
    -- Split partitions
    , COALESCE(stl.order_id, ord.order_id) AS order_id
    , COALESCE(stl.option_id, ord.option_id) AS option_id
    -- Sales dimensions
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
    -- Sales metrics
    , COALESCE(stl.order_quantity, ord.order_quantity, 0) AS order_quantity
    , COALESCE(stl.payment_amount, ord.payment_amount, 0) AS payment_amount
    , COALESCE(stl.settlement_amount, 0) AS supply_amount
    , COALESCE(stl.delivery_fee, 0) AS delivery_fee
  FROM rocket_settlement AS stl
  FULL OUTER JOIN rocket_order AS ord
    USING (vendor_id, order_id, option_id)
  -- Resolve bundle_product_ids
  LEFT JOIN {{ ref('relation__cpg_itm_to_sbn_ids') }} AS rel
    ON COALESCE(stl.option_id, ord.option_id) = rel.option_id
  LEFT JOIN {{ source('coupang', 'vendor') }} AS vdr
    ON COALESCE(stl.vendor_id, ord.vendor_id) = vdr.vendor_id
),{#

-- Step 2: explode bundle products and attach cost data

#} exploded_product_order AS (
  SELECT
      ord.order_date
    -- Split partitions
    , ord.order_id
    , ord.option_id
    -- Sales dimensions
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
    -- Sales metrics
    , ord.order_quantity
    , ord.payment_amount
    , ord.supply_amount
    , COALESCE(prd.org_price, itm.org_price, 0) + COALESCE(itm.extra_cost, 0) AS org_price
    , ord.delivery_fee
    , itm.delivery_group
    -- Sales partition key
  FROM order_detail AS ord
  CROSS JOIN LATERAL unnest(string_to_array(ord.bundle_product_ids, ',')) AS t(bundle_product)
  LEFT JOIN product_renewal_mapping AS renewal
    ON (string_to_array(bundle_product, ':'))[1] = renewal.product_id_new
      AND ord.order_date < renewal.renewal_date
  LEFT JOIN ecount_product AS prd
    ON COALESCE(
          renewal.product_id_old
        , (string_to_array(bundle_product, ':'))[1]
      ) = prd.product_id
  LEFT JOIN {{ source('core', 'item') }} AS itm
    ON COALESCE(
          renewal.product_id_old
        , (string_to_array(bundle_product, ':'))[1]
      ) = itm.product_id
),{#

-- Step 3: add delivery extra cost per order option before amount allocation

#} product_order_with_delivery_extra AS (
  SELECT
      ord.order_date
    -- Split partitions
    , ord.order_id
    , ord.option_id
    -- Sales dimensions
    , ord.vendor_id
    , ord.product_id
    , ord.product_quantity
    , ord.order_status
    -- Sales metrics
    , ord.order_quantity
    , ord.payment_amount
    , ord.supply_amount
    , ord.org_price * ord.product_quantity * ord.order_quantity AS supply_cost
    , (COALESCE(MAX(dlv.extra_cost) OVER (PARTITION BY vendor_id, order_id, option_id), 0)
      + ord.delivery_fee) AS delivery_fee
    -- Allocation metrics
    , COUNT(*) OVER (PARTITION BY ord.vendor_id, ord.order_id, ord.option_id) AS bundle_product_count
    , (CASE
        WHEN ord.order_status = 6 THEN 0
        ELSE ord.org_price * ord.product_quantity * ord.order_quantity
      END)::numeric AS cost_amount
  FROM exploded_product_order AS ord
  LEFT JOIN product_delivery_unit AS unit
    ON ord.product_id = unit.product_id
  LEFT JOIN delivery_group AS dlv
    ON ord.delivery_group = dlv.delivery_group
      AND (ord.product_quantity * ord.order_quantity * COALESCE(unit.unit, 1)
        BETWEEN dlv.min_unit AND dlv.max_unit)
),{#

-- Step 4: allocate amounts across bundle products by cost weight

#} product_order_with_split_amount AS (
  -- Step 4-3: adjust rounding remainders to preserve the original totals
  SELECT
      order_date
    -- Split partitions
    , order_id
    , option_id
    -- Sales dimensions
    , vendor_id
    , product_id
    , product_quantity
    , order_status
    -- Sales metrics
    , order_quantity
    , (CASE
        WHEN order_option_offset = 1
          THEN payment_amount - SUM(payment_amount_split) OVER (PARTITION BY vendor_id, order_id, option_id)
        ELSE 0
      END) + payment_amount_split AS payment_amount
    , (CASE
        WHEN order_option_offset = 1
          THEN supply_amount - SUM(supply_amount_split) OVER (PARTITION BY vendor_id, order_id, option_id)
        ELSE 0
      END) + supply_amount_split AS supply_amount
    , supply_cost
    , (CASE
        WHEN order_option_offset = 1
          THEN delivery_fee - SUM(delivery_fee_split) OVER (PARTITION BY vendor_id, order_id, option_id)
        ELSE 0
      END) + delivery_fee_split AS delivery_fee
    -- Allocation metrics
    , bundle_product_count
    , cost_amount
  FROM (
    -- Step 4-2: split amounts by cost weight
    SELECT
        *
      , COALESCE(ROUND(payment_amount * cost_weight, 0)::integer, 0) AS payment_amount_split
      , COALESCE(ROUND(supply_amount * cost_weight, 0)::integer, 0) AS supply_amount_split
      , COALESCE(ROUND(delivery_fee * cost_weight, 0)::integer, 0) AS delivery_fee_split
    FROM (
      SELECT
          *
        -- Step 4-1: calculate cost weights within each order option
        , cost_amount / NULLIF(SUM(cost_amount) OVER (PARTITION BY vendor_id, order_id, option_id), 0) AS cost_weight
        , ROW_NUMBER() OVER (PARTITION BY vendor_id, order_id, option_id ORDER BY product_id) AS order_option_offset
      FROM product_order_with_delivery_extra
      WHERE bundle_product_count > 1
    ) AS t0_
  ) AS t1_
),{#

-- Step 5: aggregate daily sales

#} sales_daily AS (
  SELECT
      vendor_id
    , product_id
    , product_quantity
    , order_status
    , SUM(order_quantity) AS order_quantity
    , SUM(payment_amount) AS payment_amount
    , SUM(supply_amount) AS supply_amount
    , SUM(supply_cost) AS supply_cost
    , SUM(delivery_fee) AS delivery_fee
    , order_date
  FROM (
    (SELECT * FROM product_order_with_delivery_extra WHERE bundle_product_count = 1)
    UNION ALL
    (SELECT * FROM product_order_with_split_amount)
  ) AS t_
  GROUP BY order_date, vendor_id, product_id, product_quantity, order_status
){#

#} SELECT * FROM sales_daily
