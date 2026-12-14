-- Campaign: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    advertiser_id BIGINT NOT NULL
  , campaign_id BIGINT NOT NULL
  , campaign_name VARCHAR
  , campaign_type VARCHAR
  , objective_type VARCHAR
  , is_enabled BOOLEAN
  , is_deleted BOOLEAN
  , budget INTEGER
  , create_time TIMESTAMP
  , modify_time TIMESTAMP
  , PRIMARY KEY (campaign_id)
);

-- Campaign: bulk_insert
INSERT INTO {{ table }}
SELECT
    TRY_CAST(advertiser_id AS BIGINT) AS advertiser_id
  , TRY_CAST(campaign_id AS BIGINT) AS campaign_id
  , campaign_name
  , campaign_automation_type AS campaign_type
  , objective_type
  , COALESCE(operation_status = 'ENABLE', FALSE) AS is_enabled
  , COALESCE(ends_with(secondary_status, '_DELETE'), FALSE) AS is_deleted
  , TRY_CAST(budget AS INTEGER) AS budget
  , TRY_STRPTIME(create_time, '%Y-%m-%d %H:%M:%S') AS create_time
  , TRY_STRPTIME(modify_time, '%Y-%m-%d %H:%M:%S') AS modify_time
FROM {{ rows }}
ON CONFLICT DO NOTHING;

-- Campaign: campaign_type
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'MANUAL' AS code, '수동 캠페인' AS name)
  , STRUCT(1 AS seq, 'SMART_PLUS' AS code, 'Smart+ 캠페인' AS name)
  , STRUCT(2 AS seq, 'UPGRADED_SMART_PLUS' AS code, '업그레이드된 Smart+ 캠페인' AS name)
]);

-- Campaign: objective_type
-- Enumerations | https://business-api.tiktok.com/portal/docs/enumerations-appendix/v1.3#anchor-2-5

-- Campaign: secondary_status
-- Enumerations | https://business-api.tiktok.com/portal/docs/enumerations-appendix/v1.3#anchor-2-12


-- Adgroup: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    advertiser_id BIGINT NOT NULL
  , campaign_id BIGINT NOT NULL
  , adgroup_id BIGINT NOT NULL
  , adgroup_name VARCHAR
  , shopping_ads_type VARCHAR
  , product_source VARCHAR
  , promotion_type VARCHAR
  , optimization_event VARCHAR
  , optimization_goal VARCHAR
  , is_enabled BOOLEAN
  , is_deleted BOOLEAN
  , create_time TIMESTAMP
  , modify_time TIMESTAMP
  , PRIMARY KEY (adgroup_id)
);

-- Adgroup: bulk_insert
INSERT INTO {{ table }}
SELECT
    TRY_CAST(advertiser_id AS BIGINT) AS advertiser_id
  , TRY_CAST(campaign_id AS BIGINT) AS campaign_id
  , TRY_CAST(adgroup_id AS BIGINT) AS adgroup_id
  , adgroup_name
  , shopping_ads_type
  , product_source
  , promotion_type
  , optimization_event
  , optimization_goal
  , COALESCE(operation_status = 'ENABLE', FALSE) AS is_enabled
  , COALESCE(ends_with(secondary_status, '_DELETE'), FALSE) AS is_deleted
  , TRY_STRPTIME(create_time, '%Y-%m-%d %H:%M:%S') AS create_time
  , TRY_STRPTIME(modify_time, '%Y-%m-%d %H:%M:%S') AS modify_time
FROM {{ rows }}
ON CONFLICT DO NOTHING;

-- Adgroup: shopping_ads_type
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'VIDEO' AS code, '동영상 쇼핑 광고' AS description)
  , STRUCT(1 AS seq, 'LIVE' AS code, '라이브 쇼핑 광고' AS description)
  , STRUCT(2 AS seq, 'PRODUCT_SHOPPING_ADS' AS code, '상품 쇼핑 광고' AS description)
  , STRUCT(3 AS seq, 'CATALOG_LISTING_ADS' AS code, '카탈로그 상품 목록 광고' AS description)
  , STRUCT(4 AS seq, 'UNSET' AS code, '설정되지 않음' AS description)
]);

-- Adgroup: product_source
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'UNSET' AS code, '설정되지 않음' AS description)
  , STRUCT(1 AS seq, 'CATALOG' AS code, '상품 카탈로그' AS description)
  , STRUCT(2 AS seq, 'STORE' AS code, 'TikTok Shop' AS description)
  , STRUCT(3 AS seq, 'SHOWCASE' AS code, 'TikTok 쇼케이스' AS description)
]);

-- Adgroup: promotion_type
-- Enumerations | https://business-api.tiktok.com/portal/docs/enumerations-appendix/v1.3#anchor-2-27

-- Adgroup: optimization_event
-- Enumerations | https://business-api.tiktok.com/portal/docs/conversion-events/v1.3

-- Adgroup: optimization_goal
-- Enumerations | https://business-api.tiktok.com/portal/docs/enumerations-appendix/v1.3#anchor-2-24

-- Adgroup: secondary_status
-- Enumerations | https://business-api.tiktok.com/portal/docs/enumerations-appendix/v1.3#anchor-2-2


-- Ad: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    advertiser_id BIGINT NOT NULL
  , campaign_id BIGINT NOT NULL
  , adgroup_id BIGINT NOT NULL
  , ad_id BIGINT NOT NULL
  , ad_name VARCHAR
  , is_enabled BOOLEAN
  , is_deleted BOOLEAN
  , create_time TIMESTAMP
  , modify_time TIMESTAMP
  , PRIMARY KEY (ad_id)
);

-- Ad: bulk_insert
INSERT INTO {{ table }}
SELECT
    TRY_CAST(advertiser_id AS BIGINT) AS advertiser_id
  , TRY_CAST(campaign_id AS BIGINT) AS campaign_id
  , TRY_CAST(adgroup_id AS BIGINT) AS adgroup_id
  , TRY_CAST(ad_id AS BIGINT) AS ad_id
  , ad_name
  , COALESCE(operation_status = 'ENABLE', FALSE) AS is_enabled
  , COALESCE(ends_with(secondary_status, '_DELETE'), FALSE) AS is_deleted
  , TRY_STRPTIME(create_time, '%Y-%m-%d %H:%M:%S') AS create_time
  , TRY_STRPTIME(modify_time, '%Y-%m-%d %H:%M:%S') AS modify_time
FROM {{ rows }}
ON CONFLICT DO NOTHING;

-- Ad: secondary_status
-- Enumerations | https://business-api.tiktok.com/portal/docs/enumerations-appendix/v1.3#anchor-2-4