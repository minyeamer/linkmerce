from __future__ import annotations

from linkmerce.common.transform import DuckDBTransformer


class SyncReport(DuckDBTransformer):
    """틱톡 실시간 광고 성과를 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `SyncReport`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: tiktok_sync_report`

    Parameters
    ----------
    **NOTE** DuckDB 쿼리 실행에 필요한 파라미터를 `transform` 메서드 호출 시 함께 전달해야 한다.

    advertiser_id: int | str
        틱톡 광고 계정 ID
    """

    extractor = "SyncReport"
    tables = {"table": "tiktok_sync_report"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "data.list",
        fields = {
            "dimensions": ["stat_time_day", "campaign_id", "adgroup_id", "ad_id", "ad_type"],
            "metrics": ["spend", "impressions", "clicks", "reach", "conversion"]
        },
    )
    params = {"advertiser_id": "$advertiser_id"}


class AsyncReport(SyncReport):
    """틱톡 대용량 광고 보고서를 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `AsyncReport`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `CsvTransformer: bytes -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: tiktok_async_report`

    Parameters
    ----------
    **NOTE** DuckDB 쿼리 실행에 필요한 파라미터를 `transform` 메서드 호출 시 함께 전달해야 한다.

    advertiser_id: int | str
        틱톡 광고 계정 ID
    """

    extractor = "AsyncReport"
    tables = {"table": "tiktok_async_report"}
    parser = "csv"
    parser_config = dict(
        header = 1,
        fields = [
            "stat_time_day", "campaign_id", "adgroup_id", "ad_id", "ad_type",
            "spend", "impressions", "clicks", "reach", "conversion"
        ],
    )
    params = {"advertiser_id": "$advertiser_id"}
