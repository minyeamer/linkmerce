from __future__ import annotations

from linkmerce.common.transform import JsonTransformer, DuckDBTransformer


class Campaign(DuckDBTransformer):
    """토스쇼핑 광고 캠페인 목록을 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Campaign`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: toss_campaign`

    Parameters
    ----------
    merchant_id: int | str
        토스쇼핑 상점 ID
    """

    extractor = "Campaign"
    tables = {"table": "toss_campaign"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "success.items",
        fields = {
            "campaign": [
                "id", "name", "objective", "deliveryStatus", "dailyBudget", "startDate",
                {"endDate": None}, "isEnabled", "isDeleted", {"singleAdSetId": None},
            ]
        },
    )
    params = {"merchant_id": "$merchant_id"}


class AdSet(DuckDBTransformer):
    """토스쇼핑 광고세트 목록을 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `AdSet`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: toss_ad_set`

    Parameters
    ----------
    merchant_id: int | str
        토스쇼핑 상점 ID
    """

    extractor = "AdSet"
    tables = {"table": "toss_ad_set"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "success.items",
        fields = {
            "adSet": [
                "id", "name", "campaignId", "dailyBudget", {"unitPrice": None}, "targetRoas",
                "isEnabled", "deliveryStatus", "biddingStrategy", "isDeleted",
            ]
        },
    )
    params = {"merchant_id": "$merchant_id"}


class Ad(DuckDBTransformer):
    """토스쇼핑 광고 목록을 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Ad`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: toss_ad`

    Parameters
    ----------
    merchant_id: int | str
        토스쇼핑 상점 ID
    campaign_id: int | str
        토스쇼핑 광고 캠페인 ID
    ad_set_id: int | str
        토스쇼핑 광고세트 ID
    """

    extractor = "Ad"
    tables = {"table": "toss_ad"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "success.items",
        fields = {
            "adCreative": [
                "id", "productId", "productName", "itemId", "itemName", "isEnabled",
                "itemCount", {"recommendPrice": None}, "thumbnailUrl", "isDeleted",
            ]
        },
    )
    params = {"merchant_id": "$merchant_id", "ad_target": "$ad_target"}


class PerformanceReport(DuckDBTransformer):
    """토스쇼핑 광고 성과 보고서를 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `PerformanceReport`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `ExcelTransformer: bytes -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: toss_adreport`

    Parameters
    ----------
    merchant_id: int | str
        토스쇼핑 상점 ID
    """

    extractor = "PerformanceReport"
    tables = {"table": "toss_adreport"}
    parser = "excel"
    parser_config = dict(
        fields = [
            "일자", "캠페인 ID", "광고 세트 ID", "광고 ID", "상품 ID", "옵션 ID",
            "노출수", "클릭수", "총 전환 판매수량", "직접 전환 판매수량", "총 전환 주문건수",
            "직접 전환 주문건수", "총 전환 거래액", "직접 전환 거래액", "집행 광고비",
        ],
    )
    params = {"merchant_id": "$merchant_id"}
