from __future__ import annotations

from linkmerce.common.transform import DuckDBTransformer


class Campaign(DuckDBTransformer):
    """틱톡 캠페인 목록를 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Campaign`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: list[dict] -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: tiktok_campaign`
    """

    extractor = "Campaign"
    tables = {"table": "tiktok_campaign"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "data.list",
        fields = [
            "advertiser_id", "campaign_id", "campaign_name", "create_time", "modify_time",
            "objective_type", "campaign_automation_type", "operation_status", "secondary_status",
            "budget"
        ],
    )


class Adgroup(DuckDBTransformer):
    """틱톡 광고 그룹 목록를 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Adgroup`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: list[dict] -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: tiktok_adgroup`
    """

    extractor = "Adgroup"
    tables = {"table": "tiktok_adgroup"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "data.list",
        fields = [
            "advertiser_id", "campaign_id", "adgroup_id", "adgroup_name",
            "create_time", "modify_time", "shopping_ads_type", "product_source",
            "promotion_type", "optimization_event", "optimization_goal",
            "operation_status", "secondary_status"
        ],
    )


class Ad(DuckDBTransformer):
    """틱톡 광고 목록를 DuckDB 테이블로 변환 및 적재한다.

    - **Extractor**: `Ad`

    - **Parser** ( *parser_class: input_type -> output_type* ):
        `JsonTransformer: dict -> list[dict]`

    - **Table** ( *table_key: table_name* ):
        `table: tiktok_ad`
    """

    extractor = "Ad"
    tables = {"table": "tiktok_ad"}
    parser = "json"
    parser_config = dict(
        dtype = dict,
        scope = "data.list",
        fields = [
            "advertiser_id", "campaign_id", "adgroup_id", "ad_id", "ad_name",
            "create_time", "modify_time", "operation_status", "secondary_status"
        ],
    )
