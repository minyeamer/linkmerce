from __future__ import annotations

from linkmerce.common.transform import DuckDBTransformer


class Order(DuckDBTransformer):
    """토스쇼핑 주문 내역 조회 결과를 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Order`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Tables** ( *table_key: table_name (description)* ):
        1. `order: toss_order` (주문 정보)
        2. `option: toss_order_item` (주문 옵션 정보)

    Parameters
    ----------
    merchant_id: int | str
        토스쇼핑 상점 ID
    """

    extractor = "Order"
    tables = {"order": "toss_order", "item": "toss_order_item"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "success.results",
        fields = [
            "orderId", "orderProductId", "orderProductStatus", "shippingTrackingNumber",
            "productName", "productId", "optionName", "quantity", "orderedAt", "confirmedAt",
            "deliveryStartAt", "deliveredAt", "canceledAt", "price", "deliveryFee",
            "itemId", "isAdClick", "deliveryType",
        ],
    )
    params = {"merchant_id": "$merchant_id"}
