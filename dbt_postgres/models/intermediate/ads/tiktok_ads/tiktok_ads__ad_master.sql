{{
  config(
    materialized = 'table',
    schema = 'xfm_ads'
  )
}}

WITH{#

#} ad_id_to_sbn_ids AS (
  SELECT
      ad_id
    , ad_level
    , bundle_product_ids
  FROM {{ source('relation', 'ad_id_to_sbn_ids') }}
  WHERE platform_name = '틱톡'
),{#

#} campaign_type_mapping AS (
  {{ tiktok_ads__campaign_type_mapping() }}
),{#

#} shopping_ads_type_mapping AS (
  {{ tiktok_ads__shopping_ads_type_mapping() }}
),{#

#} ad_master AS (
  SELECT
      ad.advertiser_id
    , acc.account_name
    -- Campaign attributes
    , ad.campaign_id
    , cmp.campaign_name
    , campaign_type.label AS campaign_type
    -- Adgroup attributes
    , ad.adgroup_id
    , grp.adgroup_name
    , shopping_ads_type.label AS shopping_ads_type
    -- Ad attributes
    , ad.ad_id
    , ad.ad_name
    , COALESCE(cmp.is_enabled AND grp.is_enabled AND ad.is_enabled, ad.is_enabled) AS is_enabled
    , COALESCE(cmp.is_deleted OR grp.is_deleted OR ad.is_deleted, ad.is_deleted) AS is_deleted
    , COALESCE(
          rel_ad.bundle_product_ids
        , rel_grp.bundle_product_ids
        , rel_cmp.bundle_product_ids
      ) AS bundle_product_ids
    , ad.create_time
    , ad.modify_time
    -- Sort key
    , (
        (CASE WHEN COALESCE(cmp.is_deleted OR grp.is_deleted OR ad.is_deleted, ad.is_deleted) THEN 2 ELSE 1 END)  * 100 * 100 * 100
        + COALESCE(acc.account_seq, 99)                                                                           * 100 * 100
        + COALESCE(campaign_type.seq, 99)                                                                         * 100
        + COALESCE(shopping_ads_type.seq, 99)
      ) AS sort_key
  FROM {{ source('tiktok_ads', 'ad') }} AS ad
  LEFT JOIN {{ source('tiktok_ads', 'account') }} AS acc
    ON ad.advertiser_id = acc.advertiser_id
  LEFT JOIN {{ source('tiktok_ads', 'campaign') }} AS cmp
    ON ad.campaign_id = cmp.campaign_id
  LEFT JOIN {{ source('tiktok_ads', 'adgroup') }} AS grp
    ON ad.adgroup_id = grp.adgroup_id
  -- Map codes to labels
  LEFT JOIN campaign_type_mapping AS campaign_type
    ON cmp.campaign_type = campaign_type.code
  LEFT JOIN shopping_ads_type_mapping AS shopping_ads_type
    ON grp.shopping_ads_type = shopping_ads_type.code
  -- Resolve bundle_product_ids
  LEFT JOIN (SELECT * FROM ad_id_to_sbn_ids WHERE ad_level = 0) AS rel_cmp
    ON ad.campaign_id::text = rel_cmp.ad_id
  LEFT JOIN (SELECT * FROM ad_id_to_sbn_ids WHERE ad_level = 1) AS rel_grp
    ON ad.adgroup_id::text = rel_grp.ad_id
  LEFT JOIN (SELECT * FROM ad_id_to_sbn_ids WHERE ad_level = 2) AS rel_ad
    ON ad.ad_id::text = rel_ad.ad_id
){#

#} SELECT * FROM ad_master
