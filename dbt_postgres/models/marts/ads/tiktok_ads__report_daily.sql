{{
  config(
    materialized = 'tvf',
    meta = {
      'params': [
        {'name': 'DS_START_DATE', 'type': 'date'},
        {'name': 'DS_END_DATE', 'type': 'date'}
      ]
    },
    schema = 'tiktok_ads',
    alias = 'report_daily'
  )
}}

WITH{#

#} ad_type_mapping AS (
  {{ tiktok_ads__ad_type_mapping() }}
){#

#} SELECT
  -- Account attributes
    insight.advertiser_id
  , account.account_name
  -- Campaign attributes
  , master.campaign_id
  , master.campaign_name
  , COALESCE(master.campaign_type, '-') AS campaign_type
  -- Adgroup attributes
  , master.adgroup_id
  , master.adgroup_name
  , COALESCE(master.shopping_ads_type, '-') AS shopping_ads_type
  -- Ad attributes
  , insight.ad_id
  , master.ad_name
  , COALESCE(ad_type.label, '-') AS ad_type
  -- Product attributes
  , insight.product_id
  , product.item_id
  , COALESCE(product.item_seq, 99999999) AS item_seq
  , COALESCE(product.team_name, '담당팀 없음') AS team_name
  , COALESCE(product.brand_name, '브랜드 없음') AS brand_name
  , COALESCE(product.category_name1, '-') AS category_name1
  , COALESCE(product.category_name2, '-') AS category_name2
  , COALESCE(product.category_name3, '-') AS category_name3
  , COALESCE(product.category_name4, '-') AS category_name4
  , COALESCE(product.color, '-') AS color
  , COALESCE(product.product_name, '-') AS product_name
  -- Insight metrics
  , insight.impression_count
  , insight.click_count
  , insight.reach_count
  , insight.conv_count
  , insight.ad_cost
  , insight.ymd
FROM {{ ref('tiktok_ads__insight_daily') }} AS insight
LEFT JOIN {{ source('tiktok_ads', 'account') }} AS account
  ON insight.advertiser_id = account.advertiser_id
LEFT JOIN {{ ref('tiktok_ads__ad_master') }} AS master
  ON insight.ad_id = master.ad_id
LEFT JOIN {{ ref('core__product_master') }} AS product
  ON insight.product_id = product.product_id
LEFT JOIN ad_type_mapping AS ad_type
  ON insight.ad_type = ad_type.code
WHERE insight.ymd BETWEEN DS_START_DATE AND DS_END_DATE
