from __future__ import annotations

from linkmerce.common.transform import DuckDBTransformer


class Settlement(DuckDBTransformer):
    """토스쇼핑 정산 내역을 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Settlement`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: toss_settlement`
    """

    extractor = "Settlement"
    tables = {"table": "toss_settlement"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "success.items",
        fields = [
            "orderId", "orderProductId", "merchantId", "transactionTs", "payoutDate",
            "productId", "stockId", "orderProductStatus", "stepType", "quantity", "orderProductPrice",
            "payFee", "payVat", "productFee", "productVat", "tossPayDiscount", "tossPayPoint",
            "settlementAmount", "deliveryFeeAmount",
            "shoppingDiscountToss", "shoppingDiscountMerchant", "payoutBaseDate",
        ],
    )
