from __future__ import annotations

from linkmerce.core.toss.shopping import TossShopping

from typing import TypedDict, TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Literal, Sequence
    from pytz import BaseTzInfo
    from requests import Response
    import datetime as dt

SINGLE_PAGE = 1


class AdTarget(TypedDict, total=False):
    """광고 목록 조회 옵션."""
    campaign_id: int | str
    ad_set_id: int | str


class ReportOptions(TypedDict, total=False):
    """보고서 조회 옵션."""
    today_only: bool
    tzinfo: BaseTzInfo | str | None
    wait_seconds: int
    wait_interval: int


class TossShoppingAds(TossShopping):
    """토스쇼핑 로그인 쿠키를 가지고 광고 데이터를 조회하는 공통 클래스.

    - **URL**: https://shopping-seller.toss.im/ads

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `cookies` 인자로 로그인 쿠키 문자열을 반드시 전달해야 한다.

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID
    """

    api_url = "https://shopping-merchant-api.toss.im"
    version = "v3"

    @property
    def url(self) -> str:
        ads_path = "/shopping-ads/merchant/ads"
        return self.concat_path(self.api_url, "api-public", self.version, ads_path, self.path)

    def build_request_url(self, path: str) -> str:
        ads_path = "/shopping-ads/merchant/ads"
        return self.concat_path(self.api_url, "api-public", self.version, ads_path, path)


class _AdManagement(TossShoppingAds):
    """캠페인, 광고세트, 광고 등 광고 관리 내 데이터를 조회하는 공통 클래스."""

    method = "GET"
    page_start = 1
    date_format = "%Y-%m-%d"

    def count_total(self, response: dict, **kwargs) -> int:
        """HTTP 응답에서 전체 페이지 수를 추출한다."""
        from linkmerce.utils.nested import hier_get
        return hier_get(response, "success.paging.totalPage")

    def parse_date_params(
            self,
            start_date: dt.date | str | Literal[":last_7_days:"] = ":last_7_days:",
            end_date: dt.date | str | Literal[":last_7_days:", ":start_date:"] = ":last_7_days:",
        ) -> dict[str, dt.date | str]:
        """시작일과 종료일의 예약 문자열을 날짜 객체로 변환한다."""
        from linkmerce.utils.date import today
        start_date = today(days=6, delta='-') if start_date == ":last_7_days:" else start_date
        end_date = today() if end_date == ":last_7_days:" else end_date
        return {
            "start_date": start_date,
            "end_date": (start_date if end_date == ":start_date:" else end_date),
        }

    def build_request_params(
            self,
            start_date: dt.date | str,
            end_date: dt.date | str,
            is_deleted: bool = False,
            page: int = 1,
            **kwargs
        ) -> dict:
        return {
            "from": str(start_date),
            "to": str(end_date),
            **({"isDeleted": "true"} if is_deleted else dict()),
            "page": page,
        }


class Campaign(_AdManagement):
    """토스쇼핑 광고 캠페인 목록을 조회하는 클래스.

    - **Menu**: 판매 도구 > 광고 관리 > 광고 관리 > 전체 캠페인
    - **API**: https://shopping-merchant-api.toss.im/api-public/v3/shopping-ads/merchant/ads/campaigns/v2
    - **Referer**: https://shopping-seller.toss.im/ads

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `cookies` 인자로 로그인 쿠키 문자열을 반드시 전달해야 한다.

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID

    **NOTE** 인스턴스 생성 시 `options` 인자로 `PaginateAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        페이지 요청 간 대기 시간(초). 기본값은 `1.1`
    tqdm_options: dict | None
        페이지 순회 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수
    """

    path = "/campaigns/v2"
    default_options = {"PaginateAll": {"request_delay": 1.1}}

    @TossShoppingAds.with_session
    def extract(
            self,
            start_date: dt.date | str | Literal[":last_7_days:"] = ":last_7_days:",
            end_date: dt.date | str | Literal[":last_7_days:", ":start_date:"] = ":last_7_days:",
            is_deleted: bool = False,
            **kwargs
        ) -> list[dict]:
        """캠페인 목록을 조회해 JSON 형식으로 반환한다.

        Parameters
        ----------
        start_date: dt.date | str
            조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":last_7_days:"`: 오늘 기준 6일 전 날짜 (기본값)
        end_date: dt.date | str
            조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":last_7_days:"`: 오늘 날짜 (기본값)
                - `":start_date:"`: `start_date`와 동일한 날짜
        is_deleted: bool
            삭제된 캠페인 조회 여부
                - `True`: 삭제된 캠페인만 조회
                - `False`: 삭제되지 않은 캠페인 조회 (기본값)

        Returns
        -------
        list[dict]
            캠페인 목록
        """
        return self.paginate_all(
                    self.request_json,
                    counter = self.count_total,
                    max_page_size = SINGLE_PAGE,
                    page_start = self.page_start,
                ).run(
                    **self.parse_date_params(start_date, end_date),
                    merchant_id = self.merchant_id,
                    is_deleted = is_deleted,
                )

    def build_request_headers(self, **kwargs) -> dict[str, str]:
        return self.get_request_headers() | {"referer": (self.origin + "/ads")}


class AdSet(_AdManagement):
    """토스쇼핑 광고세트 목록을 조회하는 클래스.

    - **Menu**: 판매 도구 > 광고 관리 > 광고 관리 > 캠페인 목록 > 광고 세트 목록
    - **API**: https://shopping-merchant-api.toss.im/api-public/v3/shopping-ads/merchant/ads/campaigns/{campaign_id}/ad-sets/v2
    - **Referer**: https://shopping-seller.toss.im/ads

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `cookies` 인자로 로그인 쿠키 문자열을 반드시 전달해야 한다.

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID

    **NOTE** 인스턴스 생성 시 `options` 인자로 `PaginateAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        페이지 요청 간 대기 시간(초). 기본값은 `1.1`
    tqdm_options: dict | None
        페이지 순회 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수

    **NOTE** 인스턴스 생성 시 `options` 인자로 `RequestEachPages` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        캠페인별 요청 간 대기 시간(초). 기본값은 `1.1`
    tqdm_options: dict | None
        반복 요청 작업 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수
    """

    path = "/campaigns/{campaign_id}/ad-sets/v2"
    default_options = {
        "PaginateAll": {"request_delay": 1.1},
        "RequestEachPages": {"request_delay": 1.1},
    }

    @TossShoppingAds.with_session
    def extract(
            self,
            campaign_id: int | str | Sequence[int | str],
            start_date: dt.date | str | Literal[":last_7_days:"] = ":last_7_days:",
            end_date: dt.date | str | Literal[":last_7_days:", ":start_date:"] = ":last_7_days:",
            is_deleted: bool = False,
            **kwargs
        ) -> list[dict]:
        """광고세트 목록을 조회해 JSON 형식으로 반환한다.

        Parameters
        ----------
        campaign_id: int | str | Sequence[int | str]
            캠페인 ID. 단일 값 또는 배열
        start_date: dt.date | str
            조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":last_7_days:"`: 오늘 기준 6일 전 날짜 (기본값)
        end_date: dt.date | str
            조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":last_7_days:"`: 오늘 날짜 (기본값)
                - `":start_date:"`: `start_date`와 동일한 날짜
        is_deleted: bool
            삭제된 광고세트 조회 여부
                - `True`: 삭제된 광고세트만 조회
                - `False`: 삭제되지 않은 광고세트 조회 (기본값)

        Returns
        -------
        list[dict]
            광고세트 목록
        """
        return (self.request_each_pages(self.request_json_safe)
                .partial(
                    **self.parse_date_params(start_date, end_date),
                    is_deleted = is_deleted,
                    merchant_id = self.merchant_id,
                ).expand(campaign_id = campaign_id)
                .all_pages(self.count_total, SINGLE_PAGE, self.page_start)
                .run())

    def build_request_message(self, campaign_id: int | str, **kwargs) -> dict:
        """캠페인 ID를 광고세트 조회 경로에 붙인다."""
        path = self.path.format(campaign_id=campaign_id)
        kwargs["url"] = self.build_request_url(path)
        return super().build_request_message(campaign_id=campaign_id, **kwargs)

    def build_request_headers(self, campaign_id: int | str, **kwargs) -> dict[str, str]:
        return self.get_request_headers() | {"referer": (self.origin + f"/ads/{campaign_id}")}


class Ad(_AdManagement):
    """토스쇼핑 광고 목록을 조회하는 클래스.

    - **Menu**: 판매 도구 > 광고 관리 > 광고 관리 > 캠페인 목록 > (광고 세트 목록) > 광고 목록
    - **API**: https://shopping-merchant-api.toss.im/api-public/v3/shopping-ads/merchant/ads/campaigns/{campaign_id}/ad-sets/{ad_set_id}/ad-creatives/v2
    - **Referer**: https://shopping-seller.toss.im/ads/{campaign_id}/{ad_set_id}

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `cookies` 인자로 로그인 쿠키 문자열을 반드시 전달해야 한다.

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID

    **NOTE** 인스턴스 생성 시 `options` 인자로 `PaginateAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        페이지 요청 간 대기 시간(초). 기본값은 `1.1`
    tqdm_options: dict | None
        페이지 순회 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수

    **NOTE** 인스턴스 생성 시 `options` 인자로 `RequestEachPages` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        광고세트별 요청 간 대기 시간(초). 기본값은 `1.1`
    tqdm_options: dict | None
        반복 요청 작업 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수
    """

    path = "/campaigns/{campaign_id}/ad-sets/{ad_set_id}/ad-creatives/v2"
    default_options = {
        "PaginateAll": {"request_delay": 1.1},
        "RequestEachPages": {"request_delay": 1.1},
    }

    @TossShoppingAds.with_session
    def extract(
            self,
            ad_target: AdTarget | Sequence[AdTarget],
            start_date: dt.date | str | Literal[":last_7_days:"] = ":last_7_days:",
            end_date: dt.date | str | Literal[":last_7_days:", ":start_date:"] = ":last_7_days:",
            is_deleted: bool = False,
            **kwargs
        ) -> list[dict]:
        """광고 목록을 조회해 JSON 형식으로 반환한다.

        Parameters
        ----------
        ad_target: dict | Sequence[dict]
            캠페인 ID 및 광고세트 ID 조합. 단일 딕셔너리 또는 배열
                - `campaign_id`: _int | str_, 캠페인 ID
                - `ad_set_id`: _int | str_, 광고세트 ID
        start_date: dt.date | str
            조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":last_7_days:"`: 오늘 기준 6일 전 날짜 (기본값)
        end_date: dt.date | str
            조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":last_7_days:"`: 오늘 날짜 (기본값)
                - `":start_date:"`: `start_date`와 동일한 날짜
        is_deleted: bool
            삭제된 광고 조회 여부
                - `True`: 삭제된 광고만 조회
                - `False`: 삭제되지 않은 광고 조회 (기본값)

        Returns
        -------
        list[dict]
            광고 목록
        """
        return (self.request_each_pages(self.request_json_safe)
                .partial(
                    **self.parse_date_params(start_date, end_date),
                    is_deleted = is_deleted,
                    merchant_id = self.merchant_id,
                ).expand(ad_target = ad_target)
                .all_pages(self.count_total, SINGLE_PAGE, self.page_start)
                .run())

    def build_request_message(self, ad_target: AdTarget, **kwargs) -> dict:
        """캠페인 ID 및 광고세트 ID를 광고 조회 경로에 붙인다."""
        path = self.path.format(campaign_id=ad_target["campaign_id"], ad_set_id=ad_target["ad_set_id"])
        kwargs["url"] = self.build_request_url(path)
        return super().build_request_message(ad_target=ad_target, **kwargs)

    def build_request_headers(self, ad_target: AdTarget, **kwargs) -> dict[str, str]:
        referer = "/ads/{}/{}".format(ad_target["campaign_id"], ad_target["ad_set_id"])
        return self.get_request_headers() | {"referer": (self.origin + referer)}


class PerformanceReport(TossShoppingAds):
    """토스쇼핑 광고 성과 보고서를 생성 및 다운로드하는 클래스.

    - **Menu**: 판매 도구 > 광고 관리 > 성과 보고서
    - **Docs**: https://shopping-docs.toss.im/ads
    - **Referer**: https://shopping-seller.toss.im/ads/performance-report

    성과 보고서에 대한 열이름과 설명은 토스쇼핑의 성과 용어 알아보기 문서를 참고한다.
    - https://shopping-docs.toss.im/ads/performance/glossary

    보고서 생성 → 파일 생성 → 다운로드 → 삭제 순서로 워크플로우를 실행한다.

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `cookies` 인자로 로그인 쿠키 문자열을 반드시 전달해야 한다.

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID

    **NOTE** 인스턴스 생성 시 `options` 인자로 `CursorAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
    """

    date_format = "%Y-%m-%d"

    @TossShoppingAds.with_session
    def extract(
            self,
            report_name: str,
            start_date: dt.date | str,
            end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
            dimensions: Sequence[str] | None = None,
            metrics: Sequence[str] | None = None,
            report_options: ReportOptions | None = None,
            **kwargs,
        ) -> dict[str, bytes]:
        """성과 보고서를 생성하고 엑셀 파일 형식으로 다운로드 받는다. 다운로드 후 생성된 보고서를 삭제한다.

        Parameters
        ----------
        report_name: str
            보고서명
        start_date: dt.date | str
            조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
        end_date: dt.date | str
            조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
        dimensions: Sequence[str] | None
            조회할 기준열 목록. 생략 시 클래스에 정의된 `dimensions` 속성을 사용한다.
        metrics: Sequence[str] | None
            조회할 성과열 목록. 생략 시 클래스에 정의된 `metrics` 속성을 사용한다.
        report_options: dict | None
            보고서 조회 옵션
                - `today_only`: _bool_, 오늘 생성된 보고서만 조회할지 여부. 기본값은 `False`
                - `tzinfo`: _BaseTzInfo | str | None_, 오늘 날짜를 계산할 시간대
                - `wait_seconds`: _int_, 보고서 생성을 기다리는 최대 시간(초). 기본값은 `60`
                - `wait_interval`: _int_, 보고서 생성 여부를 확인하는 조회 간격(초). 기본값은 `1`

        Returns
        -------
        dict[str, bytes]
            `{파일명: 엑셀 바이너리}` 구조의 성과 보고서 다운로드 결과
        """
        self.create_report(report_name, start_date, end_date, dimensions, metrics)
        report_id = self.get_report_id(report_name, **(report_options or dict()))
        try:
            export_id = self.export_report(report_id)
            try:
                self.wait_export(export_id, **(report_options or dict()))
                return {f"{report_name}.xlsx": self.download_report(export_id)}
            finally:
                self.delete_export(export_id)
        finally:
            self.delete_report(report_id)

    ############################## Create #############################

    def create_report(
            self,
            report_name: str,
            start_date: dt.date | str,
            end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
            dimensions: Sequence[str] | None = None,
            metrics: Sequence[str] | None = None,
        ):
        """지정된 기간, 기준, 성과에 대한 성과 보고서를 만든다."""
        path = "/performance/report/v2"
        body = {
            "name": report_name,
            "query": {
                "dimensions": {
                    "fields": list(dimensions or self.dimensions.keys()),
                },
                "metrics": {
                    "fields": list(metrics or self.metrics.keys()),
                },
                "dateRange": {
                    "type": "ABSOLUTE",
                    "startDate": str(start_date),
                    "endDate": (str(start_date) if end_date == ":start_date:" else str(end_date)),
                },
            }
        }
        with self.request("POST", path, json=body) as response:
            response.raise_for_status()
            if (response.json() or dict()).get("resultType") != "SUCCESS":
                raise RuntimeError("Failed to create the performance report.")

    ############################### List ##############################

    def get_report_id(
            self,
            report_name: str,
            today_only: bool = True,
            tzinfo: BaseTzInfo | str | None = None,
            wait_seconds: int = 60,
            wait_interval: int = 1,
        ) -> int:
        """요청한 보고서명과 이름이 같은 성과 보고서를 찾아 ID를 반환한다."""
        from linkmerce.utils.date import today
        import time
        created_at = str(today(tzinfo=tzinfo)) if today_only else None
        for _ in range(0, max(wait_seconds, 1), max(wait_interval, 1)):
            items = self.list_report()
            try:
                for item in items:
                    if item["name"] == report_name:
                        if (not today_only) or (item["createdAt"] == created_at):
                            return item["id"]
                time.sleep(wait_interval)
            except:
                raise RuntimeError("Failed to retrieve the list of created reports.")
        raise RuntimeError("Failed to retrieve the created report.")

    def list_report(self) -> list[dict]:
        """생성된 보고서 목록을 조회한다."""
        path = "/performance/report/v3/summaries"
        with self.request("GET", path, params={"page": 1, "size": 50}) as response:
            response.raise_for_status()
            return response.json()["success"]["items"]

    ############################## Export #############################

    def export_report(self, report_id: int) -> int:
        """보고서를 다운로드하기 위해 파일을 생성하고 파일의 ID를 반환한다."""
        path = f"/performance/report/v2/{report_id}/export/async"
        with self.request("POST", path) as response:
            response.raise_for_status()
            return response.json()["success"]["exportId"]

    def wait_export(
            self,
            export_id: int,
            wait_seconds: int = 60,
            wait_interval: int = 1,
            **kwargs
        ):
        """파일 생성 요청 후 완료 여부를 주기적으로 확인하면서 대기한다."""
        import time
        for _ in range(0, max(wait_seconds, 1), max(wait_interval, 1)):
            data = self.list_export()
            try:
                for item in data:
                    if (item["exportId"] == export_id) and (item["status"] == "COMPLETED"):
                        return
                time.sleep(wait_interval)
            except:
                raise RuntimeError("Failed to retrieve the exported file list.")
        raise RuntimeError("Failed to export the file completely.")

    def list_export(self) -> list[dict]:
        """생성된 파일 목록을 조회한다."""
        path = "/performance/report/v2/export"
        with self.request("GET", path) as response:
            response.raise_for_status()
            return response.json()["success"]["data"]

    ############################# Download ############################

    def download_report(self, export_id: int) -> bytes:
        """생성된 파일 ID로부터 엑셀 바이너리 형태의 성과 보고서를 다운로드한다."""
        path = f"/performance/report/v2/export/{export_id}/download"
        with self.request("GET", path) as response:
            response.raise_for_status()
            return self.parse(response.content, merchant_id=self.merchant_id)

    ############################## Delete #############################

    def delete_export(self, export_id: int) -> bool:
        """생성된 보고서 파일을 삭제한다."""
        path = f"/performance/report/v2/export/{export_id}"
        with self.request("DELETE", path) as response:
            response.raise_for_status()
            return response.json()["resultType"] == "SUCCESS"

    def delete_report(self, report_id: int) -> bool:
        """생성된 보고서를 삭제한다."""
        path = f"/performance/report/{report_id}"
        with self.request("DELETE", path) as response:
            response.raise_for_status()
            return response.json()["resultType"] == "SUCCESS"

    ############################## Common #############################

    def request(self, method: str, path: str, params=None, data=None, json=None, **kwargs) -> Response:
        """토스쇼핑 광고 성과 보고서 경로를 대상으로 HTTP 요청을 보낸다."""
        if "url" not in kwargs:
            kwargs["url"] = self.build_request_url(path)
        if "headers" not in kwargs:
            kwargs["headers"] = self.build_request_headers(path)
        return super().request(method, params=params, data=data, json=json, **kwargs)

    def build_request_headers(self, path: str, **kwargs) -> dict[str, str]:
        """토스쇼핑 광고 성과 보고서 경로에 대한 요청 헤더를 생성한다."""
        headers = self.get_request_headers()
        if path.endswith("/report/v2"): # create_report
            return headers | {
                "content-type": "application/json",
                "referer": (self.origin + "/ads/performance-report/create"),
            }
        return headers | {"referer": (self.origin + "/ads/performance-report")}

    @property
    def dimensions(self) -> dict[str, str]:
        """기준 Dimensions의 영문명과 한글명 매핑을 반환한다."""
        return {
            "TIME": "일자",
            "CAMPAIGN_ID": "캠페인 ID",
            "CAMPAIGN_NAME": "캠페인",
            "AD_SET_ID": "광고 세트 ID",
            "AD_SET_NAME": "광고 세트",
            "AD_CREATIVE_ID": "광고 ID",
            "AD_CREATIVE_NAME": "광고",
            "PRODUCT_ID": "상품 ID",
            "PRODUCT_NAME": "상품",
            "TACA_ITEM_ID": "옵션 ID",
            "TACA_ITEM_NAME": "옵션",
        }

    @property
    def metrics(self) -> dict[str, str]:
        """성과 Metrics의 영문명과 한글명 매핑을 반환한다."""
        return {
            "IMPRESSION_COUNT": "노출수",
            "CLICK_COUNT": "클릭수",
            "CLICK_RATE": "클릭률",
            "TOTAL_CONVERSION_RATE": "총 전환율",
            "CONVERSION_RATE": "전환율",
            "INDIRECT_CONVERSION_RATE": "간접 전환율",
            "TOTAL_SOLD_QUANTITY": "총 전환 판매수량",
            "SOLD_QUANTITY": "직접 전환 판매수량",
            "INDIRECT_SOLD_QUANTITY": "간접 전환 판매수량",
            "TOTAL_ORDER_COUNT": "총 전환 주문건수",
            "ORDER_COUNT": "직접 전환 주문건수",
            "INDIRECT_ORDER_COUNT": "간접 전환 주문건수",
            "TOTAL_GMV": "총 전환 거래액",
            "GMV": "직접 전환 거래액",
            "INDIRECT_GMV": "간접 전환 거래액",
            "TOTAL_ROAS": "총 전환 광고수익률",
            "ROAS": "직접 전환 광고수익률",
            "INDIRECT_ROAS": "간접 전환 광고수익률",
            "AD_PAID_COST": "집행 광고비",
            "COST_PER_CLICK": "클릭당 비용",
        }
