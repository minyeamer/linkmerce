from __future__ import annotations

from linkmerce.common.transform import DuckDBTransformer


class Order(DuckDBTransformer):
    """토스쇼핑 주문 내역 조회 결과를 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Order`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Tables** ( *table_key: table_name (description)* ):
        1. `order: toss_order` (주문 정보)
        2. `delivery: toss_order_delivery` (주문 배송 정보)
        3. `detail: toss_order_detail` (주문 상세 정보)
        4. `option: toss_order_item` (주문 옵션 정보)

    Parameters
    ----------
    merchant_id: int | str
        토스쇼핑 상점 ID
    """

    extractor = "Order"
    tables = {
        "order": "toss_order",
        "delivery": "toss_order_delivery",
        "detail": "toss_order_detail",
        "item": "toss_order_item",
    }
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "success.results",
        fields = [
            "orderedAt", "canceledAt", "confirmedAt", "dispatchedAt", "orderId", "orderProductId",
            "productId", "stockId", "productItemId", "ordererName", "zipCode",
            "productName", "optionName", "quantity", "price", "originPrice",
            "totalDiscountPrice", "tossShoppingDiscount", "tossPayDiscount", "tossPayPoint",
            "orderProductStatus", "shippingTrackingNumber", "deliveryFee", "orderType",
        ],
    )
    params = {"merchant_id": "$merchant_id"}
