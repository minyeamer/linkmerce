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

#} objective_type_mapping AS (
  {{ tiktok_ads__objective_type_mapping() }}
),{#

#} campaign_master AS (
  SELECT
      cmp.advertiser_id
    , acc.account_name
    -- Campaign attributes
    , cmp.campaign_id
    , cmp.campaign_name
    , campaign_type.label AS campaign_type
    , objective_type.label AS objective_type
    , cmp.is_enabled
    , cmp.is_deleted
    , cmp.budget
    , cmp.create_time
    , cmp.modify_time
    -- Sort key
    , (
        (CASE WHEN cmp.is_deleted THEN 2 ELSE 1 END)  * 100 * 100
        + COALESCE(acc.account_seq, 99)               * 100
        + COALESCE(campaign_type.seq, 99)
      ) AS sort_key
  FROM {{ source('tiktok_ads', 'campaign') }} AS cmp
  LEFT JOIN {{ source('tiktok_ads', 'account') }} AS acc
    ON cmp.advertiser_id = acc.advertiser_id
  -- Map codes to labels
  LEFT JOIN campaign_type_mapping AS campaign_type
    ON cmp.campaign_type = campaign_type.code
  LEFT JOIN objective_type_mapping AS objective_type
    ON cmp.objective_type = objective_type.code
){#

#} SELECT * FROM campaign_master
