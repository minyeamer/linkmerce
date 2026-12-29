-- Settlement: create
CREATE TABLE IF NOT EXISTS {{ table }} (
    order_id BIGINT NOT NULL
  , order_product_id BIGINT NOT NULL
  , merchant_id BIGINT NOT NULL
  , product_id BIGINT NOT NULL
  , stock_id BIGINT
  , order_status TINYINT -- {0: '정상', 1: '취소'}
  , step_type TINYINT -- {0: '결제', 1: '환불'}
  , order_quantity INTEGER
  , settlement_amount INTEGER
  , order_price INTEGER
  , payment_fee INTEGER
  , product_fee INTEGER
  , shopping_discount_toss INTEGER
  , shopping_discosunt_merchant INTEGER
  , toss_pay_discount INTEGER
  , toss_pay_point INTEGER
  , delivery_fee INTEGER
  , payment_dt TIMESTAMP
  , confirm_date DATE
  , settlement_date DATE
  , PRIMARY KEY (merchant_id, order_product_id)
);

-- Settlement: bulk_insert
INSERT INTO {{ table }}
SELECT
    orderId AS order_id
  , orderProductId AS order_product_id
  , merchantId AS merchant_id
  , productId AS product_id
  , stockId AS stock_id
  , (CASE orderProductStatus
      WHEN 'CONFIRMED_ORDER' THEN 0
      WHEN 'CANCELED_PAYMENT' THEN 1
    ELSE NULL END) AS order_status
  , (CASE stepType
      WHEN 'PAY' THEN 0
      WHEN 'REFUND' THEN 1
    ELSE NULL END) AS step_type
  , quantity AS order_quantity
  , settlementAmount AS settlement_amount
  , orderProductPrice AS order_price
  , payFee + payVat AS payment_fee
  , productFee + productVat AS product_fee
  , shoppingDiscountToss AS shopping_discount_toss
  , shoppingDiscountMerchant AS shopping_discosunt_merchant
  , tossPayDiscount AS toss_pay_discount
  , tossPayPoint AS toss_pay_point
  , deliveryFeeAmount AS delivery_fee
  , TRY_CAST(transactionTs AS TIMESTAMP) AS payment_dt
  , TRY_CAST(payoutBaseDate AS DATE) AS confirm_date
  , TRY_CAST(payoutDate AS DATE) AS settlement_date
FROM {{ rows }}
WHERE orderProductId IS NOT NULL
  AND TRY_CAST(transactionTs AS TIMESTAMP) IS NOT NULL
ON CONFLICT DO NOTHING;