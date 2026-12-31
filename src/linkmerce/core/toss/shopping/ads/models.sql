-- Campaign: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    campaign_id BIGINT NOT NULL
  , campaign_name VARCHAR
  , merchant_id BIGINT NOT NULL
  , objective VARCHAR
  , delivery_status VARCHAR
  , is_enabled BOOLEAN
  , is_deleted BOOLEAN
  , daily_budget INTEGER
  , start_date DATE
  , end_date DATE
  , single_ad_set_id BIGINT
  , PRIMARY KEY (campaign_id)
);

-- Campaign: bulk_insert
INSERT INTO {{ table }}
SELECT
    campaign.id AS campaign_id
  , campaign.name AS campaign_name
  , $merchant_id AS merchant_id
  , campaign.objective AS objective
  , campaign.deliveryStatus AS delivery_status
  , campaign.isEnabled AS is_enabled
  , campaign.isDeleted AS is_deleted
  , campaign.dailyBudget AS daily_budget
  , campaign.startDate AS start_date
  , campaign.endDate AS end_date
  , campaign.singleAdSetId AS single_ad_set_id
FROM {{ rows }}
ON CONFLICT DO NOTHING;


-- AdSet: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    ad_set_id BIGINT NOT NULL
  , ad_set_name VARCHAR
  , merchant_id BIGINT NOT NULL
  , campaign_id BIGINT NOT NULL
  , bidding_strategy VARCHAR
  , delivery_status VARCHAR
  , is_enabled BOOLEAN
  , is_deleted BOOLEAN
  , daily_budget INTEGER
  , unit_price INTEGER
  , target_roas INTEGER
  , PRIMARY KEY (ad_set_id)
);

-- AdSet: bulk_insert
INSERT INTO {{ table }}
SELECT
    adSet.id AS ad_set_id
  , adSet.name AS ad_set_name
  , $merchant_id AS merchant_id
  , adSet.campaignId AS campaign_id
  , adSet.biddingStrategy AS bidding_strategy
  , adSet.deliveryStatus AS delivery_status
  , adSet.isEnabled AS is_enabled
  , adSet.isDeleted AS is_deleted
  , adSet.dailyBudget AS daily_budget
  , adSet.unitPrice AS unit_price
  , adSet.targetRoas AS target_roas
FROM {{ rows }}
ON CONFLICT DO NOTHING;


-- Ad: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    ad_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , campaign_id BIGINT NOT NULL
  , ad_set_id BIGINT NOT NULL
  , product_id BIGINT NOT NULL
  , item_id BIGINT NOT NULL
  , product_name VARCHAR
  , item_name VARCHAR
  , image_url VARCHAR
  , is_enabled BOOLEAN
  , is_deleted BOOLEAN
  , item_count INTEGER
  , recommend_price INTEGER
  , PRIMARY KEY (ad_id)
);

-- Ad: bulk_insert
INSERT INTO {{ table }}
SELECT
    adCreative.id AS ad_id
  , $merchant_id AS merchant_id
  , $ad_target.campaign_id AS campaign_id
  , $ad_target.ad_set_id AS ad_set_id
  , adCreative.productId AS product_id
  , adCreative.itemId AS item_id
  , adCreative.productName AS product_name
  , adCreative.itemName AS item_name
  , adCreative.thumbnailUrl AS image_url
  , adCreative.isEnabled AS is_enabled
  , adCreative.isDeleted AS is_deleted
  , adCreative.itemCount AS item_count
  , adCreative.recommendPrice AS recommend_price
FROM {{ rows }}
ON CONFLICT DO NOTHING;


-- PerformanceReport: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    merchant_id BIGINT NOT NULL
  , campaign_id BIGINT NOT NULL
  , ad_set_id BIGINT NOT NULL
  , ad_id BIGINT NOT NULL
  , product_id BIGINT NOT NULL
  , item_id BIGINT NOT NULL
  , impression_count INTEGER
  , click_count INTEGER
  , ad_cost INTEGER
  , sold_quantity INTEGER
  , direct_sold_quantity INTEGER
  , conv_count INTEGER
  , direct_conv_count INTEGER
  , conv_amount INTEGER
  , direct_conv_amount INTEGER
  , ymd DATE NOT NULL
  , PRIMARY KEY (ymd, merchant_id, ad_id, item_id)
);

-- PerformanceReport: bulk_insert
INSERT INTO {{ table }}
SELECT
    $merchant_id AS merchant_id
  , "캠페인 ID" AS campaign_id
  , "광고 세트 ID" AS ad_set_id
  , "광고 ID" AS ad_id
  , "상품 ID" AS product_id
  , "옵션 ID" AS item_id
  , "노출수" AS impression_count
  , "클릭수" AS click_count
  , "집행 광고비" AS ad_cost
  , "총 전환 판매수량" AS sold_quantity
  , "직접 전환 판매수량" AS direct_sold_quantity
  , "총 전환 주문건수" AS conv_count
  , "직접 전환 주문건수" AS direct_conv_count
  , "총 전환 거래액" AS conv_amount
  , "직접 전환 거래액" AS direct_conv_amount
  , TRY_CAST("일자" AS DATE) AS ymd
FROM {{ rows }}
WHERE TRY_CAST("일자" AS DATE) IS NOT NULL
ON CONFLICT DO NOTHING;