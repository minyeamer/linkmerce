-- SyncReport: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    advertiser_id BIGINT NOT NULL
  , campaign_id BIGINT NOT NULL
  , adgroup_id BIGINT NOT NULL
  , ad_id BIGINT NOT NULL
  , ad_type VARCHAR NOT NULL
  , impression_count INTEGER
  , click_count INTEGER
  , reach_count INTEGER
  , ad_cost INTEGER
  , conv_count INTEGER
  , ymd DATE NOT NULL
  , PRIMARY KEY (ymd, ad_id, ad_type)
);

-- SyncReport: bulk_insert
INSERT INTO {{ table }}
SELECT
    TRY_CAST($advertiser_id AS BIGINT) AS advertiser_id
  , TRY_CAST(dimensions.campaign_id AS BIGINT) AS campaign_id
  , TRY_CAST(dimensions.adgroup_id AS BIGINT) AS adgroup_id
  , TRY_CAST(dimensions.ad_id AS BIGINT) AS ad_id
  , dimensions.ad_type AS ad_type
  , CAST(metrics.impressions AS INTEGER) AS impression_count
  , CAST(metrics.clicks AS INTEGER) AS click_count
  , CAST(metrics.reach AS INTEGER) AS reach_count
  , CAST(metrics.spend AS INTEGER) AS ad_cost
  , CAST(metrics.conversion AS INTEGER) AS conv_count
  , CAST(dimensions.stat_time_day AS DATE) AS ymd
FROM {{ rows }};


-- AsyncReport: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    advertiser_id BIGINT NOT NULL
  , campaign_id BIGINT NOT NULL
  , adgroup_id BIGINT NOT NULL
  , ad_id BIGINT NOT NULL
  , ad_type VARCHAR NOT NULL
  , impression_count INTEGER
  , click_count INTEGER
  , reach_count INTEGER
  , ad_cost INTEGER
  , conv_count INTEGER
  , ymd DATE NOT NULL
  , PRIMARY KEY (ymd, ad_id, ad_type)
);

-- AsyncReport: bulk_insert
INSERT INTO {{ table }}
SELECT
    TRY_CAST($advertiser_id AS BIGINT) AS advertiser_id
  , TRY_CAST(campaign_id AS BIGINT) AS campaign_id
  , TRY_CAST(adgroup_id AS BIGINT) AS adgroup_id
  , TRY_CAST(ad_id AS BIGINT) AS ad_id
  , ad_type
  , CAST(impressions AS INTEGER) AS impression_count
  , CAST(clicks AS INTEGER) AS click_count
  , CAST(reach AS INTEGER) AS reach_count
  , CAST(spend AS INTEGER) AS ad_cost
  , CAST(conversion AS INTEGER) AS conv_count
  , CAST(stat_time_day AS DATE) AS ymd
FROM {{ rows }};