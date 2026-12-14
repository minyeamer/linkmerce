{{
  config(
    materialized = 'table',
    schema = 'xfm_ads'
  )
}}

WITH{#

#} campaign_type_mapping AS (
  {{ tiktok_ads__campaign_type_mapping() }}
),{#

#} shopping_ads_type_mapping AS (
  {{ tiktok_ads__shopping_ads_type_mapping() }}
),{#

#} product_source_mapping AS (
  {{ tiktok_ads__product_source_mapping() }}
),{#

#} promotion_type_mapping AS (
  {{ tiktok_ads__promotion_type_mapping() }}
),{#

#} optimization_event_mapping AS (
  {{ tiktok_ads__optimization_event_mapping() }}
),{#

#} optimization_goal_mapping AS (
  {{ tiktok_ads__optimization_goal_mapping() }}
),{#

#} adgroup_master AS (
  SELECT
      grp.advertiser_id
    , acc.account_name
    -- Campaign attributes
    , grp.campaign_id
    , cmp.campaign_name
    , campaign_type.label AS campaign_type
    -- Adgroup attributes
    , grp.adgroup_id
    , grp.adgroup_name
    , shopping_ads_type.label AS shopping_ads_type
    , product_source.label AS product_source
    , promotion_type.label AS promotion_type
    , optimization_event.label AS optimization_event
    , optimization_goal.label AS optimization_goal
    , COALESCE(cmp.is_enabled AND grp.is_enabled, grp.is_enabled) AS is_enabled
    , COALESCE(cmp.is_deleted OR grp.is_deleted, grp.is_deleted) AS is_deleted
    , grp.create_time
    , grp.modify_time
    -- Sort key
    , (
        (CASE WHEN COALESCE(cmp.is_deleted OR grp.is_deleted, grp.is_deleted) THEN 2 ELSE 1 END)  * 100 * 100 * 100
        + COALESCE(acc.account_seq, 99)                                                           * 100 * 100
        + COALESCE(campaign_type.seq, 99)                                                         * 100
        + COALESCE(shopping_ads_type.seq, 99)
      ) AS sort_key
  FROM {{ source('tiktok_ads', 'adgroup') }} AS grp
  LEFT JOIN {{ source('tiktok_ads', 'account') }} AS acc
    ON grp.advertiser_id = acc.advertiser_id
  LEFT JOIN {{ source('tiktok_ads', 'campaign') }} AS cmp
    ON grp.campaign_id = cmp.campaign_id
  -- Map codes to labels
  LEFT JOIN campaign_type_mapping AS campaign_type
    ON cmp.campaign_type = campaign_type.code
  LEFT JOIN shopping_ads_type_mapping AS shopping_ads_type
    ON grp.shopping_ads_type = shopping_ads_type.code
  LEFT JOIN product_source_mapping AS product_source
    ON grp.product_source = product_source.code
  LEFT JOIN promotion_type_mapping AS promotion_type
    ON grp.promotion_type = promotion_type.code
  LEFT JOIN optimization_event_mapping AS optimization_event
    ON grp.optimization_event = optimization_event.code
  LEFT JOIN optimization_goal_mapping AS optimization_goal
    ON grp.optimization_goal = optimization_goal.code
){#

#} SELECT * FROM adgroup_master
