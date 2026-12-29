from __future__ import annotations

from linkmerce.common.transform import JsonTransformer, DuckDBTransformer


class Product(DuckDBTransformer):
    """토스쇼핑에 등록된 상품 목록을 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Product`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: toss_product`

    Parameters
    ----------
    merchant_id: int | str
        토스쇼핑 상점 ID
    """

    extractor = "Product"
    tables = {"table": "toss_product"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "success.products",
        fields = ["id", {"images.0.url": None}, "brandName", "name", "salePrice", "exposureStatus", "regTs"],
    )
    params = {"merchant_id": "$merchant_id"}


class ProductDetailParser(JsonTransformer):
    """토스쇼핑 상품 상세 정보를 파싱하는 클래스."""

    dtype = dict
    scope = "success"
    fields = [
        "id", "merchantId", "productName", "brandName", "isSingleOption", "searchTags", "leafCategoryId",
        {"categories": [{str(level): [{"id": None}, {"name": None}]} for level in range(5)]},
        {"productThumbnails.0.productThumbnailUrl": None},
        {"deliveryPolicy": ["deliveryType", "deliveryMethod", "deliveryFee"]},
    ]


class ItemDetailParser(JsonTransformer):
    """토스쇼핑 상품 상세 정보로부터 상품 옵션 목록을 파싱하는 클래스."""

    dtype = dict
    scope = "success"
    fields = [
        "id", "merchantId",
        {"item": [
            "productItemId", "quantity", "originPrice", "regularSalePrice",
            {"salesOptions": [{str(level): [{"key": None}, {"value": None}]} for level in range(3)]},
            {"itemThumbnails.0.itemThumbnailUrl": None}, "isMainOption",
        ]},
    ]

    def parse(self, obj: dict, **kwargs) -> list[dict]:
        return [(obj | {"item": item}) for item in obj["items"]]


class ProductDetail(DuckDBTransformer):
    """토스쇼핑 상품 옵션 목록을 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `ProductDetail`

    - **Parsers** ( *parser_class: input_type -> output_type* ):
        1. `ProductParser: dict -> list[dict]`
        2. `ItemParser: dict -> list[dict]`

    - **Tables** ( *table_key: table_name (description)* ):
        1. `product: toss_product_detail` (상품 상세 정보)
        2. `item: toss_item_detail` (옵션 상세 정보)
    """

    extractor = "ProductDetail"
    tables = {"product": "toss_product_detail", "item": "toss_item_detail"}
    parser = {"product": ProductDetailParser, "item": ItemDetailParser}


class ItemParser(JsonTransformer):
    """토스쇼핑 상품 옵션 목록을 파싱하는 클래스."""

    dtype = dict
    scope = "success.items"
    fields = [
        "productId", "productName",
        {"item": [
            "itemId", "itemName", "quantity", "isMainOption", "status.code",
            "originPrice", "salePrice",
        ]},
    ]

    def parse(self, obj: list[dict], **kwargs) -> list[dict]:
        return [(product | {"item": item}) for product in obj for item in product["productItems"]]


class Item(DuckDBTransformer):
    """토스쇼핑 상품 옵션 목록을 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Item`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `ItemParser: dict -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: toss_item`

    Parameters
    ----------
    merchant_id: int | str
        토스쇼핑 상점 ID
    """

    extractor = "Item"
    tables = {"table": "toss_item"}
    parser = ItemParser
    params = {"merchant_id": "$merchant_id"}
