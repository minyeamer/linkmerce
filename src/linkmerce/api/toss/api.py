from __future__ import annotations

from linkmerce.api.common import prepare_duckdb_extract, with_duckdb_connection

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Literal, Sequence
    from linkmerce.api.common import DuckDBResult
    from linkmerce.common.load import DuckDBConnection
    import datetime as dt


def _get_api_configs(access_key: str, secret_key: str) -> dict:
    """토스쇼핑 API 인증에 필요한 설정을 구성한다."""
    return {"access_key": access_key, "secret_key": secret_key}


def _build_transform_options(
        merchant_id: int | str,
        transform_options: dict | None = None,
    ) -> dict:
    """`Transformer` 초기화 옵션에 `merchant_id` 파라미터를 추가해 반환한다."""
    return (transform_options or dict()) | {"params": {"merchant_id": merchant_id}}


@with_duckdb_connection(table="toss_product")
def product(
        access_key: str,
        secret_key: str,
        merchant_id: int | str,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """토스쇼핑 상품 목록을 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: toss_product`

    Parameters
    ----------
    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key
    merchant_id: int | str
        토스쇼핑 상점 ID
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    DuckDBResult | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.toss.api.product.extract import Product
    from linkmerce.core.toss.api.product.transform import Product as T
    return Product(**prepare_duckdb_extract(
        T, connection, extract_options,
        transform_options = _build_transform_options(merchant_id, transform_options),
        return_type = return_type,
        configs = _get_api_configs(access_key, secret_key),
        options = {"CursorAll": {"request_delay": request_delay}},
    )).extract()


@with_duckdb_connection(tables={
    "product": "toss_product_detail",
    "item": "toss_item_detail",
})
def product_detail(
        access_key: str,
        secret_key: str,
        product_id: int | str | Sequence[int | str],
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> dict[str, DuckDBResult] | dict | list[dict] | None:
    """토스쇼핑 상품 상세 정보를 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Tables** ( *table_key: table_name (description)* ):
        1. `product: toss_product_detail` (상품 상세 정보)
        2. `item: toss_item_detail` (옵션 상세 정보)

    Parameters
    ----------
    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key
    product_id: int | str | Sequence[int | str]
        상품ID. 단일 값 또는 배열
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        상품별 요청 간 대기 시간(초). 기본값은 `0.3`
    progress: bool
        반복 요청 작업의 진행도 출력 여부. 기본값은 `True`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    dict[str, DuckDBResult] | dict | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 모든 테이블 조회 결과를 `{table_key: list[tuple]}` 구조로 반환한다.
            - `"json"`: 모든 테이블 조회 결과를 `{table_key: list[dict]}` 구조로 반환한다. (기본값)
            - `"parquet"`: 모든 테이블 조회 결과를 `{table_key: Parquet 바이너리}` 구조로 반환한다.
            - `"raw"`: 데이터 수집 후 `dict` 또는 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행한 후 `None`을 반환한다.
    """
    from linkmerce.core.toss.api.product.extract import ProductDetail
    from linkmerce.core.toss.api.product.transform import ProductDetail as T
    return ProductDetail(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        configs = _get_api_configs(access_key, secret_key),
        options = {
            "RequestEach": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}
            }
        },
    )).extract(product_id)


@with_duckdb_connection(table="toss_item")
def item(
        access_key: str,
        secret_key: str,
        merchant_id: int | str,
        product_ids: Sequence[int | str],
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """토스쇼핑 상품 옵션 그룹을 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: toss_item`

    Parameters
    ----------
    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key
    merchant_id: int | str
        토스쇼핑 상점 ID
    product_ids: Sequence[int | str]
        검색할 상품 ID 목록
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        상품 ID 그룹별 요청 간 대기 시간(초). 기본값은 `0.3`
    progress: bool
        반복 요청 작업의 진행도 출력 여부. 기본값은 `True`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    DuckDBResult | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.toss.api.product.extract import Item
    from linkmerce.core.toss.api.product.transform import Item as T
    return Item(**prepare_duckdb_extract(
        T, connection, extract_options,
        transform_options = _build_transform_options(merchant_id, transform_options),
        return_type = return_type,
        configs = _get_api_configs(access_key, secret_key),
        options = {
            "CursorAll": {
                "request_delay": request_delay,
            },
            "RequestEachCursor": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}
            },
        },
    )).extract(product_ids)


@with_duckdb_connection(tables={
    "product": "toss_product_extended",
    "item": "toss_item_extended",
})
def product_option(
        access_key: str,
        secret_key: str,
        merchant_id: int | str,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: tuple[dict | None, dict | None, dict | None] = (None, None, None),
        transform_options: tuple[dict | None, dict | None, dict | None] = (None, None, None),
    ) -> dict[str, DuckDBResult] | dict[str, list[dict]] | None:
    """토스쇼핑 상품 목록, 상품 상세 정보 및 상품 옵션 그룹을 수집하여 DuckDB 테이블에서 병합한다.

    **Tables** ( *table_key: table_name (description)* ):
        1. `product: toss_product_extended` (상품 정보)
        2. `item: toss_item_extended` (상품 옵션 정보)

    Parameters
    ----------
    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key
    merchant_id: int | str
        토스쇼핑 상점 ID
    connection: DuckDBConnection | None
        사용될 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        상품별 요청 간 대기 시간(초). 기본값은 `0.3`
    progress: bool
        반복 요청 작업의 진행률 출력 여부. 기본값은 `True`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: tuple[dict | None, dict | None, dict | None]
        `Extractor` 초기화 옵션. `(Product, ProductDetail, Item)` 순서로 튜플을 구성한다.
    transform_options: tuple[dict | None, dict | None, dict | None]
        `Transformer` 초기화 옵션. `(Product, ProductDetail, Item)` 순서로 튜플을 구성한다.

    Returns
    -------
    dict[str, DuckDBResult] | dict[str, list[dict]] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 모든 테이블 조회 결과를 `{table_key: list[tuple]}` 구조로 반환한다.
            - `"json"`: 모든 테이블 조회 결과를 `{table_key: list[dict]}` 구조로 반환한다. (기본값)
            - `"parquet"`: 모든 테이블 조회 결과를 `{table_key: Parquet 바이너리}` 구조로 반환한다.
            - `"raw"`: 데이터 수집 후 `{"product": Product, "product_detail": ProductDetail, "item": Item}`
                        구조의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.toss.api.product.extract import Product
    from linkmerce.core.toss.api.product.transform import Product as T1
    from linkmerce.api.common import get_table

    PRODUCT, PRODUCT_DETAIL, ITEM = 0, 1, 2
    product_table = get_table(transform_options[PRODUCT], default="toss_product")
    product_detail_table = get_table(
        transform_options[PRODUCT_DETAIL], table_key="product", default="toss_product_detail")
    item_table = get_table(transform_options[ITEM], default="toss_item")
    item_detail_table = get_table(
        transform_options[PRODUCT_DETAIL], table_key="item", default="toss_item_detail")

    products = Product(**prepare_duckdb_extract(
        T1, connection, extract_options[PRODUCT],
        transform_options = _build_transform_options(merchant_id, transform_options[PRODUCT]),
        return_type = return_type,
        configs = _get_api_configs(access_key, secret_key),
        options = {"CursorAll": {"request_delay": request_delay}},
    )).extract()

    if return_type == "raw":
        product_ids = [
            product["id"]
            for response in products
            for product in (response.get("success") or dict()).get("products", list())
        ]
    else:
        product_ids = connection.fetch_values(
            f"SELECT DISTINCT product_id FROM {product_table} WHERE merchant_id = {merchant_id}",
            axis = 1,
        )

    from linkmerce.core.toss.api.product.extract import ProductDetail
    from linkmerce.core.toss.api.product.transform import ProductDetail as T2

    details = ProductDetail(**prepare_duckdb_extract(
        T2, connection, extract_options[PRODUCT_DETAIL], transform_options[PRODUCT_DETAIL], return_type,
        configs = _get_api_configs(access_key, secret_key),
        options = {
            "RequestEach": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}
            }
        },
    )).extract(product_ids)

    from linkmerce.core.toss.api.product.extract import Item
    from linkmerce.core.toss.api.product.transform import Item as T3

    items = Item(**prepare_duckdb_extract(
        T3, connection, extract_options[ITEM],
        transform_options = _build_transform_options(merchant_id, transform_options[ITEM]),
        return_type = return_type,
        configs = _get_api_configs(access_key, secret_key),
        options = {
            "CursorAll": {"request_delay": request_delay},
            "RequestEachCursor": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}
            },
        },
    )).extract(product_ids)

    if return_type == "raw":
        return {"product": products, "product_detail": details, "item": items}

    product_table_ext = "toss_product_extended"
    if connection.table_exists(product_table_ext):
        keyword_product = f"INSERT INTO {product_table_ext}"
    else:
        keyword_product = f"CREATE TABLE {product_table_ext} AS"

    from textwrap import dedent
    connection.execute(
        dedent(f"""{keyword_product}
        SELECT
            P.product_id
            , P.merchant_id
            , COALESCE(D.product_name, P.product_name) AS product_name
            , COALESCE(D.brand_name, P.brand_name) AS brand_name
            , D.category_id
            , D.category_id1
            , D.category_name1
            , D.category_id2
            , D.category_name2
            , D.category_id3
            , D.category_name3
            , D.category_id4
            , D.category_name4
            , D.category_id5
            , D.category_name5
            , COALESCE(D.image_url, P.image_url) AS image_url
            , P.exposure_status
            , D.is_single_option
            , D.delivery_type
            , D.delivery_method
            , D.delivery_fee
            , P.register_dt
        FROM {product_table} AS P
        LEFT JOIN {product_detail_table} AS D
            ON P.merchant_id = D.merchant_id
            AND P.product_id = D.product_id
        WHERE P.merchant_id = {merchant_id}
        """))

    item_table_ext = "toss_item_extended"
    if connection.table_exists(item_table_ext):
        keyword_item = f"INSERT INTO {item_table_ext}"
    else:
        keyword_item = f"CREATE TABLE {item_table_ext} AS"

    connection.execute(
        dedent(f"""{keyword_item}
        SELECT
            I.product_id
            , I.item_id
            , I.merchant_id
            , D.option_group1
            , D.option_name1
            , D.option_group2
            , D.option_name2
            , D.option_group3
            , D.option_name3
            , D.image_url
            , I.item_status
            , COALESCE(D.is_main_option, I.is_main_option) AS is_main_option
            , COALESCE(D.origin_price, I.origin_price) AS origin_price
            , COALESCE(D.sales_price, I.sales_price) AS sales_price
            , COALESCE(D.stock_quantity, I.stock_quantity) AS stock_quantity
        FROM {item_table} AS I
        LEFT JOIN {item_detail_table} AS D
            ON I.merchant_id = D.merchant_id
            AND I.product_id = D.product_id
            AND I.item_id = D.item_id
        WHERE I.merchant_id = {int(merchant_id)}
        """))


@with_duckdb_connection(tables={
    "order": "toss_order",
    "delivery": "toss_order_delivery",
    "detail": "toss_order_detail",
    "item": "toss_order_item",
})
def order(
        access_key: str,
        secret_key: str,
        merchant_id: int | str,
        start_date: dt.date | str,
        end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
        status: str | None = None,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> dict[str, DuckDBResult] | list[dict] | None:
    """토스쇼핑 주문 내역을 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Tables** ( *table_key: table_name (description)* ):
        1. `order: toss_order` (주문 정보)
        2. `delivery: toss_order_delivery` (주문 배송 정보)
        3. `detail: toss_order_detail` (주문 상세 정보)
        4. `option: toss_order_item` (주문 옵션 정보)

    Parameters
    ----------
    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key
    merchant_id: int | str
        토스쇼핑 상점 ID
    start_date: dt.date | str
        조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
    end_date: dt.date | str
        조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
            - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
    status: str | None
        조회할 주문 상품 상태. 생략하면 전체 상태를 조회한다.
            - `"PAID"`: 결제완료
            - `"CANCELED_PAYMENT"`: 결제취소
            - `"PREPARING_PRODUCT"`: 상품준비중
            - `"DELIVERING"`: 배송중
            - `"DELIVERED"`: 배송완료
            - `"CONFIRMED_ORDER"`: 구매확정
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    dict[str, DuckDBResult] | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 모든 테이블 조회 결과를 `{table_key: list[tuple]}` 구조로 반환한다.
            - `"json"`: 모든 테이블 조회 결과를 `{table_key: list[dict]}` 구조로 반환한다. (기본값)
            - `"parquet"`: 모든 테이블 조회 결과를 `{table_key: Parquet 바이너리}` 구조로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행한 후 `None`을 반환한다.
    """
    from linkmerce.core.toss.api.order.extract import Order
    from linkmerce.core.toss.api.order.transform import Order as T
    return Order(**prepare_duckdb_extract(
        T, connection, extract_options,
        transform_options = _build_transform_options(merchant_id, transform_options),
        return_type = return_type,
        configs = _get_api_configs(access_key, secret_key),
        options = {"CursorAll": {"request_delay": request_delay}},
    )).extract(start_date, end_date, status)


@with_duckdb_connection(table="toss_settlement")
def settlement(
        access_key: str,
        secret_key: str,
        start_date: dt.date | str,
        end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
        date_type: str = "PAYOUT_DATE",
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """토스쇼핑 정산 내역을 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: toss_settlement`

    Parameters
    ----------
    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key
    start_date: dt.date | str
        조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
    end_date: dt.date | str
        조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
            - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
    date_type: str
        정산 조회 기준
            - `"PAYOUT_DATE"`: 정산지급일 (기본값)
            - `"PAYOUT_BASE_DATE"`: 구매확정일
            - `"TRANSACTION_DATE"`: 결제일
            - `"DIFF_SETTLEMENT_PAYOUT_DATE"`: 차액정산지급일
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    DuckDBResult | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.toss.api.settlement.extract import Settlement
    from linkmerce.core.toss.api.settlement.transform import Settlement as T
    return Settlement(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        configs = _get_api_configs(access_key, secret_key),
        options = {"CursorAll": {"request_delay": request_delay}},
    )).extract(start_date, end_date, date_type)
