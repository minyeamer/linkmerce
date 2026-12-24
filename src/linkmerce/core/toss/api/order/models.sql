-- Order: create
CREATE TABLE IF NOT EXISTS {{ order }} (
    order_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , order_type TINYINT -- {0: '원주문', 1: '교환주문'}
  , orderer_name VARCHAR
  , zip_code VARCHAR
  , order_dt TIMESTAMP NOT NULL
  , PRIMARY KEY (merchant_id, order_id)
);

CREATE TABLE IF NOT EXISTS {{ delivery }} (
    order_product_id BIGINT NOT NULL
  , order_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , invoice_no VARCHAR
  , order_status VARCHAR
  , order_status_type TINYINT -- {0: '정상', 1: '취소', 2: '교환', 3: '반품'}
  , order_dt TIMESTAMP NOT NULL
  , dispatch_dt TIMESTAMP
  , confirm_dt TIMESTAMP
  , cancel_dt TIMESTAMP
  , PRIMARY KEY (merchant_id, order_product_id)
);

CREATE TABLE IF NOT EXISTS {{ detail }} (
    order_product_id BIGINT NOT NULL
  , order_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , product_id BIGINT NOT NULL
  , item_id BIGINT NOT NULL
  , order_quantity INTEGER
  , payment_amount INTEGER
  , total_discount_price INTEGER
  , toss_shopping_discount INTEGER
  , toss_pay_discount INTEGER
  , toss_pay_point INTEGER
  , delivery_fee INTEGER
  , order_dt TIMESTAMP NOT NULL
  , PRIMARY KEY (merchant_id, order_product_id)
);

CREATE TABLE IF NOT EXISTS {{ item }} (
    product_id BIGINT NOT NULL
  , item_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , stock_id BIGINT
  , product_name VARCHAR
  , item_name VARCHAR
  , origin_price INTEGER
  , sales_price INTEGER
  , first_order_dt TIMESTAMP
  , last_order_dt TIMESTAMP
  , PRIMARY KEY (merchant_id, item_id)
);

-- Order: bulk_insert
INSERT INTO {{ order }}
SELECT
    orderId AS order_id
  , $merchant_id AS merchant_id
  , (CASE orderType
      WHEN 'NORMAL' THEN 0
      WHEN 'EXCHANGE_REPLACEMENT' THEN 1
    ELSE NULL END) AS order_type
  , ordererName AS orderer_name
  , zipCode AS zip_code
  , TRY_CAST(orderedAt AS TIMESTAMP) AS order_dt
FROM {{ rows }}
WHERE TRY_CAST(orderedAt AS TIMESTAMP) IS NOT NULL
ON CONFLICT DO NOTHING;

INSERT INTO {{ delivery }}
SELECT
    orderProductId AS order_product_id
  , orderId AS order_id
  , $merchant_id AS merchant_id
  , shippingTrackingNumber AS invoice_no
  , orderProductStatus AS order_status
  , (CASE
      WHEN orderProductStatus LIKE '%REJECTED%' THEN 0
      WHEN orderProductStatus LIKE '%CANCEL%' THEN 1
      WHEN orderProductStatus LIKE '%EXCHANGE%' THEN 2
      WHEN orderProductStatus LIKE '%RETURN%' THEN 3
      ELSE 0
    END) AS order_status_type
  , TRY_CAST(orderedAt AS TIMESTAMP) AS order_dt
  , TRY_CAST(dispatchedAt AS TIMESTAMP) AS dispatch_dt
  , TRY_CAST(confirmedAt AS TIMESTAMP) AS confirm_dt
  , TRY_CAST(canceledAt AS TIMESTAMP) AS cancel_dt
FROM {{ rows }}
WHERE TRY_CAST(orderedAt AS TIMESTAMP) IS NOT NULL
ON CONFLICT DO NOTHING;

INSERT INTO {{ detail }}
SELECT
    orderProductId AS order_product_id
  , orderId AS order_id
  , $merchant_id AS merchant_id
  , productId AS product_id
  , productItemId AS item_id
  , quantity AS order_quantity
  , price AS payment_amount
  , totalDiscountPrice AS total_discount_price
  , tossShoppingDiscount AS toss_shopping_discount
  , tossPayDiscount AS toss_pay_discount
  , tossPayPoint AS toss_pay_point
  , deliveryFee AS delivery_fee
  , TRY_CAST(orderedAt AS TIMESTAMP) AS order_dt
FROM {{ rows }}
WHERE TRY_CAST(orderedAt AS TIMESTAMP) IS NOT NULL
ON CONFLICT DO NOTHING;

INSERT INTO {{ item }}
SELECT
    productId AS product_id
  , productItemId AS item_id
  , $merchant_id AS merchant_id
  , stockId AS stock_id
  , productName AS product_name
  , optionName AS item_name
  , originPrice // NULLIF(quantity, 0) AS origin_price
  , price // NULLIF(quantity, 0) AS sales_price
  , TRY_CAST(orderedAt AS TIMESTAMP) AS first_order_dt
  , TRY_CAST(orderedAt AS TIMESTAMP) AS last_order_dt
FROM {{ rows }}
QUALIFY ROW_NUMBER() OVER (PARTITION BY productItemId ORDER BY orderedAt DESC) = 1
ON CONFLICT DO UPDATE SET
    product_id = COALESCE(EXCLUDED.product_id, product_id)
  , stock_id = COALESCE(EXCLUDED.stock_id, stock_id)
  , product_name = COALESCE(EXCLUDED.product_name, product_name)
  , item_name = COALESCE(EXCLUDED.item_name, item_name)
  , origin_price = COALESCE(EXCLUDED.origin_price, origin_price)
  , sales_price = COALESCE(EXCLUDED.sales_price, sales_price)
  , first_order_dt = LEAST(EXCLUDED.first_order_dt, first_order_dt)
  , last_order_dt = GREATEST(EXCLUDED.last_order_dt, last_order_dt);

-- Order: order_status_type
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'NORMAL' AS code, '정상' AS name)
  , STRUCT(1 AS seq, 'CANCEL' AS code, '취소' AS name)
  , STRUCT(2 AS seq, 'EXCHANGE' AS code, '교환' AS name)
  , STRUCT(3 AS seq, 'RETURN' AS code, '반품' AS name)
]);

-- Order: order_status
SELECT *
  -- 주문 관리하기 > 주문상태 흐름
  -- https://shopping-docs.toss.im/shopping-operations/order/management
FROM UNNEST([
    STRUCT(0 AS seq, 'BEFORE_PAYMENT' AS code, '결제대기' AS name)
  , STRUCT(1 AS seq, 'PAID' AS code, '결제완료' AS name)
  , STRUCT(2 AS seq, 'PREPARING_PRODUCT' AS code, '상품준비중' AS name)
  , STRUCT(3 AS seq, 'DELIVERING' AS code, '배송중' AS name)
  , STRUCT(4 AS seq, 'DELIVERED' AS code, '배송완료' AS name)
  , STRUCT(5 AS seq, 'CONFIRMED_ORDER' AS code, '구매확정' AS name)
  , STRUCT(6 AS seq, 'CLAIM_REQUESTED_CANCEL' AS code, '취소요청' AS name)
  , STRUCT(7 AS seq, 'CANCELED_PAYMENT' AS code, '결제취소' AS name)
  , STRUCT(8 AS seq, 'CLAIM_REJECTED_CANCEL' AS code, '취소거절' AS name)
  , STRUCT(9 AS seq, 'REQUESTED_EXCHANGE' AS code, '교환접수' AS name)
  , STRUCT(10 AS seq, 'ONGOING_EXCHANGE' AS code, '교환처리중' AS name)
  , STRUCT(11 AS seq, 'COMPLETED_EXCHANGE' AS code, '교환완료' AS name)
  , STRUCT(12 AS seq, 'CLAIM_REJECTED_EXCHANGE' AS code, '교환거절' AS name)
  , STRUCT(13 AS seq, 'REQUESTED_RETURN' AS code, '반품접수' AS name)
  , STRUCT(14 AS seq, 'ONGOING_RETURN' AS code, '반품처리중' AS name)
  , STRUCT(15 AS seq, 'COMPLETED_RETURN' AS code, '반품완료' AS name)
  , STRUCT(16 AS seq, 'CLAIM_REJECTED_RETURN' AS code, '반품거절' AS name)
  , STRUCT(17 AS seq, 'CLAIM_COLLECTING' AS code, '수거중' AS name)
  , STRUCT(18 AS seq, 'CLAIM_COLLECTED' AS code, '반품수거완료' AS name)
  , STRUCT(19 AS seq, 'CLAIM_DELIVERING' AS code, '재배송중' AS name)
]);