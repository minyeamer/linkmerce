-- Product: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    product_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , product_name VARCHAR
  , brand_name VARCHAR
  , image_url VARCHAR
  , exposure_status TINYINT
  , sales_price INTEGER
  , register_dt TIMESTAMP
  , PRIMARY KEY (merchant_id, product_id)
);

-- Product: bulk_insert
INSERT INTO {{ table }}
SELECT
    id AS product_id
  , $merchant_id AS merchant_id
  , name AS product_name
  , brandName AS brand_name
  , images."0".url AS image_url
  , (CASE exposureStatus
      WHEN 'UNEXPOSURE' THEN 0
      WHEN 'EXPOSURE_WAITING' THEN 1
      WHEN 'EXPOSURE' THEN 2
      WHEN 'EXPOSURE_FINISHED' THEN 3
    ELSE NULL END) AS exposure_status
  , salePrice AS sales_price
  , TRY_CAST(regTs AS TIMESTAMP) AS register_dt
FROM {{ rows }}
ON CONFLICT DO NOTHING;

-- Product: exposure_status
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'UNEXPOSURE' AS code, '미노출' AS name)
  , STRUCT(1 AS seq, 'EXPOSURE_WAITING' AS code, '노출 대기' AS name)
  , STRUCT(2 AS seq, 'EXPOSURE' AS code, '노출 중' AS name)
  , STRUCT(3 AS seq, 'EXPOSURE_FINISHED' AS code, '노출 종료' AS name)
]);


-- ProductDetail: create
CREATE TABLE IF NOT EXISTS {{ product }} (
    product_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , product_name VARCHAR
  , brand_name VARCHAR
  , category_id1 INTEGER
  , category_name1 VARCHAR
  , category_id2 INTEGER
  , category_name2 VARCHAR
  , category_id3 INTEGER
  , category_name3 VARCHAR
  , category_id4 INTEGER
  , category_name4 VARCHAR
  , category_id5 INTEGER
  , category_name5 VARCHAR
  , image_url VARCHAR
  , search_tags VARCHAR
  , is_single_option BOOLEAN
  , delivery_type TINYINT
  , delivery_method TINYINT
  , delivery_fee INTEGER
  , PRIMARY KEY (merchant_id, product_id)
);

CREATE TABLE IF NOT EXISTS {{ item }} (
    product_id BIGINT NOT NULL
  , item_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , option_group1 VARCHAR
  , option_name1 VARCHAR
  , option_group2 VARCHAR
  , option_name2 VARCHAR
  , option_group3 VARCHAR
  , option_name3 VARCHAR
  , image_url VARCHAR
  , is_main_option BOOLEAN
  , origin_price INTEGER
  , sales_price INTEGER
  , stock_quantity INTEGER
  , PRIMARY KEY (merchant_id, item_id)
);

-- ProductDetail: bulk_insert
INSERT INTO {{ product }}
SELECT
    id AS product_id
  , merchantId AS merchant_id
  , productName AS product_name
  , brandName AS brand_name
  , categories."0".id AS category_id1
  , categories."0".name AS category_name1
  , categories."1".id AS category_id2
  , categories."1".name AS category_name2
  , categories."2".id AS category_id3
  , categories."2".name AS category_name3
  , categories."3".id AS category_id4
  , categories."3".name AS category_name4
  , categories."4".id AS category_id5
  , categories."4".name AS category_name5
  , productThumbnails."0".productThumbnailUrl AS image_url
  , NULLIF(array_to_string(searchTags, ','), '') AS search_tags
  , isSingleOption AS is_single_option
  , (CASE deliveryPolicy.deliveryType
      WHEN 'NORMAL' THEN 0
      WHEN 'PREFERRED_DATE' THEN 1
      WHEN 'ARRIVAL_GUARANTEED' THEN 2
      WHEN 'NO_DELIVERY' THEN 3
    ELSE NULL END) AS delivery_type
  , (CASE deliveryPolicy.deliveryMethod
      WHEN 'NORMAL' THEN 0
      WHEN 'TODAY_DELIVERY' THEN 1
    ELSE NULL END) AS delivery_method
  , deliveryPolicy.deliveryFee AS delivery_fee
FROM {{ product_rows }}
ON CONFLICT DO NOTHING;

INSERT INTO {{ item }}
SELECT
    id AS product_id
  , item.productItemId AS item_id
  , merchantId AS merchant_id
  , item.salesOptions."0".key AS option_group1
  , item.salesOptions."0".value AS option_name1
  , item.salesOptions."1".key AS option_group2
  , item.salesOptions."1".value AS option_name2
  , item.salesOptions."2".key AS option_group3
  , item.salesOptions."2".value AS option_name3
  , item.itemThumbnails."0".itemThumbnailUrl AS image_url
  , item.isMainOption AS is_main_option
  , item.originPrice AS origin_price
  , item.regularSalePrice AS sales_price
  , item.quantity AS stock_quantity
FROM {{ item_rows }}
ON CONFLICT DO NOTHING;

-- ProductDetail: delivery_type
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'NORMAL' AS code, '일반배송' AS name)
  , STRUCT(1 AS seq, 'PREFERRED_DATE' AS code, '희망일배송' AS name)
  , STRUCT(2 AS seq, 'ARRIVAL_GUARANTEED' AS code, '도착보장' AS name)
  , STRUCT(3 AS seq, 'NO_DELIVERY' AS code, '배송없음' AS name)
]);

-- ProductDetail: delivery_method
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'NORMAL' AS code, '일반배송' AS name)
  , STRUCT(1 AS seq, 'TODAY_DELIVERY' AS code, '오늘출발' AS name)
]);


-- Item: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    product_id BIGINT NOT NULL
  , item_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , product_name VARCHAR
  , item_name VARCHAR
  , item_status TINYINT
  , is_main_option BOOLEAN
  , origin_price INTEGER
  , sales_price INTEGER
  , stock_quantity INTEGER
  , PRIMARY KEY (merchant_id, item_id)
);

-- Item: bulk_insert
INSERT INTO {{ table }}
SELECT
    productId AS product_id
  , item.itemId AS item_id
  , $merchant_id AS merchant_id
  , productName AS product_name
  , item.itemName AS item_name
  , (CASE item.status.code
      WHEN 'SOLD_OUT' THEN 0
      WHEN 'PENALTY' THEN 1
      WHEN 'SELLING' THEN 2
      WHEN 'WAITING_FOR_SALE' THEN 3
      WHEN 'REVISION_REQUIRED' THEN 4
      WHEN 'REJECTED' THEN 5
      WHEN 'INSPECTING' THEN 6
    ELSE NULL END) AS item_status
  , item.isMainOption AS is_main_option
  , item.originPrice AS origin_price
  , item.salePrice AS sales_price
  , item.quantity AS stock_quantity
FROM {{ rows }}
ON CONFLICT DO NOTHING;

-- Product: item_status
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'SOLD_OUT' AS code, '품절' AS name)
  , STRUCT(1 AS seq, 'PENALTY' AS code, '판매제한' AS name)
  , STRUCT(2 AS seq, 'SELLING' AS code, '판매중' AS name)
  , STRUCT(3 AS seq, 'WAITING_FOR_SALE' AS code, '판매대기' AS name)
  , STRUCT(4 AS seq, 'REVISION_REQUIRED' AS code, '수정요청' AS name)
  , STRUCT(5 AS seq, 'REJECTED' AS code, '판매불가' AS name)
  , STRUCT(6 AS seq, 'INSPECTING' AS code, '검수중' AS name)
]);