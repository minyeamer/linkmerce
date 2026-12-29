{{
  config(
    materialized = 'view',
    schema = 'toss',
    alias = 'product_master'
  )
}}

WITH{#

#} exposure_status_mapping AS (
  {{ toss__exposure_status_mapping() }}
),{#

#} delivery_type_mapping AS (
  {{ toss__delivery_type_mapping() }}
),{#

#} product_master AS (
  SELECT
      prd.product_id
    , prd.merchant_id
    , mer.merchant_name
    , prd.product_name
    , prd.brand_name
    , exposure_status.label AS exposure_status
    , delivery_type.label AS delivery_type
    , (CASE WHEN prd.delivery_method = 1 THEN '오늘출발' ELSE '일반배송' END) AS delivery_method
    , prd.category_id
    , prd.category_name1
    , prd.category_name2
    , prd.category_name3
    , prd.category_name4
    , prd.category_name5
    , prd.image_url
    , prd.delivery_fee
    , prd.register_dt
    -- Sort key
    , (
        COALESCE(mer.merchant_seq, 99) * 10
        + COALESCE(exposure_status.seq, 9)
      )::integer AS sort_key
  FROM {{ source('toss', 'product') }} AS prd
  LEFT JOIN {{ source('toss', 'merchant') }} AS mer
    ON prd.merchant_id = mer.merchant_id
  LEFT JOIN exposure_status_mapping AS exposure_status
    ON prd.exposure_status = exposure_status.seq
  LEFT JOIN delivery_type_mapping AS delivery_type
    ON prd.delivery_type = delivery_type.seq
){#

#} SELECT * FROM product_master
