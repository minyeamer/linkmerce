from __future__ import annotations

from linkmerce.core.tiktok.api import TikTokApi

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Literal, Sequence
    import datetime as dt


class _AdReport(TikTokApi):
    """틱톡 비즈니스 API 요청을 통해 광고 보고서를 조회하는 공통 클래스."""

    version = "v2.0"
    dimensions: list[str] = list()
    metrics: list[str] = list()

    @property
    def supported_dimensions(self) -> set[str]:
        """https://business-api.tiktok.com/portal/docs/supported-dimensions-for-ad-reports/v2.0"""
        return {
            # ID dimensions
            "advertiser_id", "campaign_id", "adgroup_id", "ad_id",
            # Time dimensions
            "stat_time_month", "stat_time_week", "stat_time_day", "stat_time_hour",
            # Targeting dimensions
            "gender", "age", "country_code", "ac", "language", "platform", "interest_category",
            "placement", "contextual_tag", "province_id", "dma_id", "interest_category_tier2",
            "interest_category_tier3", "interest_category_tier4", "device_brand_id", "behavior_id",
            "ad_type", "hashtag", "audience_tag", "additional_interest", "purchase_intention", "bucket_id",
            # Asset dimensions
            "custom_event_type", "event_source_id", "page_id", "component_name", "room_id",
            "post_id", "image_id", "video_material_id", "minis_id",
            # Search dimensions
            "search_term", "search_keyword", "match_type",
            # Product dimensions
            "catalog_id_v2", "product_id_v2", "sku_id_v2",
            # Brand dimensions
            "brand", "content_category",
        }

    @property
    def supported_metrics(self) -> set[str]:
        """https://business-api.tiktok.com/portal/docs/supported-metrics-for-ad-reports/v2.0"""
        # Core metrics only
        return {
            "spend", "billed_cost", "cash_spend", "voucher_spend", "cpc", "cpm", "impressions",
            "gross_impressions", "clicks", "ctr", "reach", "cost_per_1000_reached", "frequency",
            "conversion", "cost_per_conversion", "conversion_rate", "conversion_rate_v2",
            "real_time_conversion", "real_time_cost_per_conversion", "real_time_conversion_rate",
            "real_time_conversion_rate_v2", "result", "cost_per_result", "result_rate", "real_time_result",
            "real_time_cost_per_result", "real_time_result_rate", "secondary_goal_result",
            "cost_per_secondary_goal_result", "secondary_goal_result_rate",
        }

    @property
    def supported_metrics_for_dimensions(self) -> dict[str, set[str]]:
        """https://business-api.tiktok.com/portal/docs/supported-metrics-for-a-dimension-in-ad-reports/v2.0"""
        # Core metrics only
        return {
            "ad_type": {
                "spend", "cpc", "cpm", "impressions", "gross_impressions",
                "clicks", "ctr", "conversion", "cost_per_conversion",
                "conversion_rate", "real_time_conversion",
                "real_time_cost_per_conversion", "real_time_conversion_rate",
                "real_time_conversion_rate_v2",
            },
            "country_code": {
                "spend", "cpc", "cpm", "impressions", "gross_impressions",
                "clicks", "ctr", "reach", "cost_per_1000_reached",
                "cost_per_conversion", "conversion_rate", "real_time_conversion",
                "real_time_cost_per_conversion", "real_time_conversion_rate",
                "result", "cost_per_result", "result_rate", "real_time_result",
                "real_time_cost_per_result", "real_time_result_rate", "frequency",
            },
            "search_term": {
                "spend", "cpc", "cpm", "impressions", "clicks", "ctr",
                "conversion", "cost_per_conversion", "conversion_rate",
                "real_time_conversion", "result", "cost_per_result", "result_rate",
            },
            "page_id": {
                "spend", "cpc", "cpm", "impressions", "gross_impressions",
                "clicks", "ctr", "conversion", "cost_per_conversion",
                "conversion_rate", "conversion_rate_v2", "real_time_conversion",
                "real_time_cost_per_conversion", "real_time_conversion_rate",
                "real_time_conversion_rate_v2",
            },
            "component_name": {
                "spend", "cpc", "cpm", "impressions", "gross_impressions",
                "clicks", "ctr", "conversion", "cost_per_conversion",
                "conversion_rate", "conversion_rate_v2", "real_time_conversion",
                "real_time_cost_per_conversion", "real_time_conversion_rate",
                "real_time_conversion_rate_v2",
            },
            "room_id": {
                "spend", "cpc", "cpm", "impressions", "clicks", "ctr",
                "conversion", "cost_per_conversion", "conversion_rate",
                "conversion_rate_v2",
            },
            "post_id": {
                "spend", "cpc", "cpm", "impressions", "clicks", "ctr",
                "conversion", "cost_per_conversion", "conversion_rate",
                "conversion_rate_v2",
            },
            "hashtag": {
                "spend", "cpc", "cpm", "impressions", "gross_impressions",
                "clicks", "ctr", "conversion", "cost_per_conversion",
                "conversion_rate", "real_time_conversion",
                "real_time_cost_per_conversion", "real_time_conversion_rate",
                "real_time_conversion_rate_v2",
            },
            "audience_tag": {
                "spend", "cpc", "cpm", "impressions", "gross_impressions",
                "clicks", "ctr", "conversion", "cost_per_conversion",
                "conversion_rate", "real_time_conversion",
                "real_time_cost_per_conversion", "real_time_conversion_rate",
                "real_time_conversion_rate_v2",
            },
            "purchase_intention": {
                "spend", "cpc", "cpm", "impressions", "gross_impressions",
                "clicks", "ctr", "conversion", "cost_per_conversion",
                "conversion_rate", "real_time_conversion",
                "real_time_cost_per_conversion", "real_time_conversion_rate",
                "real_time_conversion_rate_v2",
            },
        }


class SyncReport(_AdReport):
    """틱톡 실시간 광고 성과를 조회하는 클래스.

    - **API**: https://business-api.tiktok.com/open_api/v2.0/report/integrated/get/
    - **Docs**: https://business-api.tiktok.com/portal/docs/run-a-synchronous-report/v2.0

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값을 반드시 전달해야 한다.

    access_token: str
        틱톡 비즈니스 API 액세스 토큰

    **NOTE** 인스턴스 생성 시 `options` 인자로 `PaginateAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        페이지 요청 간 대기 시간(초). 기본값은 `0.3`
    tqdm_options: dict | None
        페이지 순회 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수

    **NOTE** 인스턴스 생성 시 `options` 인자로 `RequestEachPages` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        광고 계정별 요청 간 대기 시간(초). 기본값은 `0.3`
    tqdm_options: dict | None
        반복 요청 작업 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수
    """

    method = "GET"
    path = "/report/integrated/get/"
    date_format = "%Y-%m-%d"
    days_limit = 30
    max_page_size = 1000
    page_start = 1

    dimensions = ["stat_time_day", "campaign_id", "adgroup_id", "ad_id", "ad_type"]
    metrics = ["spend", "impressions", "clicks", "reach", "conversion"]

    default_options = {
        "PaginateAll": {"request_delay": 0.3},
        "RequestEachPages": {"request_delay": 0.3},
    }

    @TikTokApi.with_session
    def extract(
            self,
            advertiser_id: int | str | Sequence[int | str],
            start_date: dt.date | str,
            end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
            dimensions: Sequence[str] | None = None,
            metrics: Sequence[str] | None = None,
            **kwargs
        ) -> list[dict]:
        """틱톡 실시간 광고 성과를 동기식 보고서 방식으로 조회한다.

        Parameters
        ----------
        advertiser_id: int | str | Sequence[int | str]
            조회할 틱톡 광고 계정 ID. 단일 값 또는 배열을 입력할 수 있다.
        start_date: dt.date | str
            조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
        end_date: dt.date | str
            조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
        dimensions: Sequence[str] | None
            광고 성과를 구분할 차원 목록 (최대 5개). 생략 시 기본 `dimensions` 속성으로 조회한다.
        metrics: Sequence[str] | None
            조회할 광고 성과 지표 목록. 생략 시 기본 `metrics` 속성으로 조회한다.

        Returns
        -------
        list[dict]
            `dimensions`와 `metrics`를 포함한 보고서 행 목록
        """
        return (self.request_each_pages(self.request_json_safe)
                .partial(
                    start_date = start_date,
                    end_date = (start_date if end_date == ":start_date:" else end_date),
                    dimensions = (list(dimensions) if dimensions is not None else self.dimensions),
                    metrics = (list(metrics) if metrics is not None else self.metrics),
                ).expand(advertiser_id = advertiser_id)
                .all_pages(self.count_total, self.max_page_size, self.page_start)
                .run())

    def count_total(self, response: dict, **kwargs) -> int:
        from linkmerce.utils.nested import hier_get
        return hier_get(response, "data.page_info.total_number")

    def build_request_json(
            self,
            advertiser_id: int | str,
            start_date: dt.date | str,
            end_date: dt.date | str,
            dimensions: list[str],
            metrics: list[str] = list(),
            page: int = 1,
            page_size: int = 100,
            **kwargs,
        ) -> dict:
        return {
            "advertiser_ids": [str(advertiser_id)],
            "start_date": str(start_date),
            "end_date": str(end_date),
            "dimensions": dimensions,
            "metrics": metrics,
            "page": page,
            "page_size": page_size,
        }


class AsyncReport(_AdReport):
    """틱톡 대용량 광고 보고서를 생성 및 다운로드하는 클래스.

    ### Create Report
    - **API**: https://business-api.tiktok.com/open_api/v2.0/report/task/create/
    - **Docs**: https://business-api.tiktok.com/portal/docs/create-an-asynchronous-report-task/v2.0

    ### Check Report
    - **API**: https://business-api.tiktok.com/open_api/v2.0/report/task/check/
    - **Docs**: https://business-api.tiktok.com/portal/docs/get-the-status-of-an-async-report-task/v2.0

    ### Download Report
    - **API**: https://business-api.tiktok.com/open_api/v2.0/report/task/download/
    - **Docs**: https://business-api.tiktok.com/portal/docs/download-the-output-of-an-async-report-task/v2.0
    - **Referer**: https://ads.tiktok.com/i18n/reporting/pivot/table/edit?reportId={report_id}&aadvid={advertiser_id}

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값을 반드시 전달해야 한다.

    access_token: str
        틱톡 비즈니스 API 액세스 토큰

    **NOTE** 인스턴스 생성 시 `options` 인자로 `RequestEach` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        광고 계정별 요청 간 대기 시간(초). 기본값은 `0.3`
    tqdm_options: dict | None
        반복 요청 작업 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수
    """

    date_format = "%Y-%m-%d"
    days_limit = 365

    dimensions = ["stat_time_day", "campaign_id", "adgroup_id", "ad_id", "ad_type"]
    metrics = ["spend", "impressions", "clicks", "reach", "conversion"]

    default_options = {"RequestEach": {"request_delay": 0.3}}

    @TikTokApi.with_session
    def extract(
            self,
            advertiser_id: int | str | Sequence[int | str],
            start_date: dt.date | str,
            end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
            dimensions: Sequence[str] | None = None,
            metrics: Sequence[str] | None = None,
            wait_seconds: int = 60,
            wait_interval: int = 1,
            **kwargs
        ) -> dict[str, str] | list[dict[str, str]]:
        """틱톡 대용량 광고 보고서를 생성하고 완료된 CSV 파일을 다운로드한다.

        Parameters
        ----------
        advertiser_id: int | str | Sequence[int | str]
            조회할 틱톡 광고 계정 ID. 단일 값 또는 배열을 입력할 수 있다.
        start_date: dt.date | str
            조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
        end_date: dt.date | str
            조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
        dimensions: Sequence[str] | None
            광고 성과를 구분할 차원 목록 (최대 5개). 생략 시 기본 `dimensions` 속성으로 조회한다.
        metrics: Sequence[str] | None
            조회할 광고 성과 지표 목록. 생략 시 기본 `metrics` 속성으로 조회한다.
        wait_seconds: int
            보고서 생성 완료를 기다리는 최대 시간(초). 기본값은 `60`   
            시간 내 보고서가 생성 완료되지 않으면 `ValueError`를 발생시킨다.
        wait_interval: int
            보고서 생성 완료 여부를 확인하는 조회 간격(초). 기본값은 `1`

        Returns
        -------
        dict[str, str] | list[dict[str, str]]
            `{파일명: CSV 텍스트}` 구조의 주문 내역 다운로드 결과 목록. 광고 계정에 따라 반환 타입이 다르다.
                - `advertiser_id`가 단일 값일 때 -> `dict[str, str]`
                - `advertiser_id`가 배열일 때 -> `list[dict[str, str]]`
                - 파일명은 다운로드 정보의 `file_name` 값을 참조한다.
        """
        return (self.request_each(self.request_report)
                .partial(
                    start_date = start_date,
                    end_date = (start_date if end_date == ":start_date:" else end_date),
                    dimensions = (list(dimensions) if dimensions is not None else self.dimensions),
                    metrics = (list(metrics) if metrics is not None else self.metrics),
                    wait_seconds = wait_seconds,
                    wait_interval = wait_interval,
                ).expand(advertiser_id = advertiser_id)
                .parse(None)
                .run())

    def request_report(
            self,
            advertiser_id: int | str,
            start_date: dt.date | str,
            end_date: dt.date | str,
            dimensions: list[str],
            metrics: list[str] = list(),
            wait_seconds: int = 60,
            wait_interval: int = 1,
        ) -> dict[str, str]:
        """단일 광고 계정에 대해 틱톡 광고 보고서를 생성 및 다운로드한다."""
        task = self.create_report(advertiser_id, start_date, end_date, dimensions, metrics)
        if self.wait_report(task["task_id"], wait_seconds, wait_interval):
            return self.download_report(task["task_id"], advertiser_id)

    def create_report(
            self,
            advertiser_id: int | str,
            start_date: dt.date | str,
            end_date: dt.date | str,
            dimensions: list[str],
            metrics: list[str] = list(),
        ) -> dict:
        """틱톡 광고 보고서 생성 요청을 보낸다."""
        body = {
            "advertiser_ids": [str(advertiser_id)],
            "start_date": str(start_date),
            "end_date": str(end_date),
            "dimensions": dimensions,
            "metrics": metrics,
            "output_format": "CSV_DOWNLOAD",
            "enable_report_title_translation": False,
        }
        headers = self.build_request_headers() | {"Content-Type": "application/json"}
        return self.request_data("POST", "/report/task/create/", json=body, headers=headers)

    def wait_report(self, task_id: str, wait_seconds: int = 60, wait_interval: int = 1) -> bool:
        """보고서 생성 요청 후 완료 여부를 주기적으로 확인하면서 대기한다."""
        import time
        for _ in range(0, max(wait_seconds, 1), max(wait_interval, 1)):
            time.sleep(wait_interval)
            if self.check_report(task_id)["status"] == "SUCCESS":
                return True
        raise RuntimeError("Failed to create the asynchronous report.")

    def check_report(self, task_id: str) -> dict:
        """틱톡 광고 보고서 생성 상태를 조회한다."""
        return self.request_data(
            method = "GET",
            path = "/report/task/check/",
            params = {"task_id": task_id},
            headers = self.build_request_headers()
        )

    def download_report(self, task_id: str, advertiser_id: int | str) -> dict[str, str]:
        """생성된 보고서 CSV 파일을 다운로드한다."""
        info = self.get_download_info(task_id)
        if (info["status"] != "SUCCESS") or (info["output_format"] != "CSV_DOWNLOAD"):
            raise RuntimeError("TikTok report output is not a completed CSV download.")

        with self.request("GET", info["download_url"], timeout=60, allow_redirects=False) as response:
            if response.status_code != 200:
                raise RuntimeError(f"TikTok report download failed with HTTP {response.status_code}.")
            csv_data = response.content.decode("utf-8-sig")
            return {info["file_name"]: self.parse(csv_data, advertiser_id=advertiser_id)}

    def get_download_info(self, task_id: str) -> dict:
        """틱톡 광고 보고서 다운로드 정보를 조회한다."""
        return self.request_data(
            method = "GET",
            path = "/report/task/download/",
            params = {"task_id": task_id},
            headers = self.build_request_headers()
        )

    def request_data(self, method: str, path: str, params = None, data = None, json = None, **kwargs) -> dict:
        """주어진 HTTP 메서드 및 경로에 대한 틱톡 API 요청을 보내고 응답 결과에서 `data`를 반환한다."""
        if "url" not in kwargs:
            kwargs["url"] = self.concat_path(self.origin, self.version, path)
        with super().request(method, params=params, data=data, json=json, **kwargs) as response:
            import json
            response.raise_for_status()
            result = json.loads(response.text)
            if self.is_valid_response(result):
                return result["data"]
