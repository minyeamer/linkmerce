{{
  config(
    materialized = 'view',
    schema = 'toss',
    alias = 'item_master'
  )
}}

WITH{#

#} item_status_mapping AS (
  {{ toss__item_status_mapping() }}
),{#

#} item_master AS (
  SELECT
      itm.product_id
    , itm.item_id
    , itm.merchant_id
    , prd.merchant_name
    , prd.product_name
    , array_to_string(ARRAY[itm.option_name1, itm.option_name2, itm.option_name3], ', ') AS option_name
    , prd.exposure_status
    , item_status.label AS item_status
    , prd.delivery_type
    , prd.delivery_method
    , prd.category_name3
    , COALESCE(prd.category_name5, prd.category_name4) AS category_name4
    , COALESCE(brd.brand_name, prd.brand_name) AS brand_name
    , COALESCE(itm.image_url, prd.image_url) AS image_url
    , itm.is_main_option
    , itm.origin_price
    , itm.sales_price
    , prd.delivery_fee
    , opt.first_order_dt
    , opt.last_order_dt
    -- Sort key
    , (
        COALESCE(prd.sort_key, 999) * 10
        + COALESCE((CASE WHEN itm.item_status IN (0, 2) THEN 2 - itm.item_status ELSE itm.item_status END), 9)
      )::integer AS sort_key
  FROM {{ source('toss', 'item') }} AS itm
  LEFT JOIN {{ ref('toss__product_master') }} AS prd
    ON itm.product_id = prd.product_id
  LEFT JOIN {{ source('toss', 'order_item') }} AS opt
    ON itm.item_id = opt.item_id
  LEFT JOIN item_status_mapping AS item_status
    ON itm.item_status = item_status.seq
  LEFT JOIN {{ source('relation', 'tos_itm_to_sbn_ids') }} AS rel
    ON itm.item_id = rel.item_id
  LEFT JOIN {{ ref('core__product_master') }} AS brd
    ON LEFT(rel.bundle_product_ids, 6) = brd.product_id
){#

#} SELECT * FROM item_master
