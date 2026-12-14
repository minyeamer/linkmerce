from __future__ import annotations

from linkmerce.core.tiktok.api import TikTokApi

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Sequence


class _AdObjects(TikTokApi):
    """틱톡 비즈니스 API 요청을 통해 광고 객체 목록을 조회하는 공통 클래스."""

    version = "v1.3"
    fields: list[str] = list()
    max_page_size = 100
    page_start = 1
    default_options = {
        "PaginateAll": {"request_delay": 0.3},
        "RequestEachPages": {"request_delay": 0.3},
    }

    @TikTokApi.with_session
    def extract(
            self,
            advertiser_id: int | str | Sequence[int | str],
            fields: Sequence[str] | None = None,
            primary_status: str | Sequence[str] | None = None,
            **kwargs
        ) -> list[dict]:
        """틱톡 광고 객체 목록을 조회해 JSON 형식으로 반환한다.

        Parameters
        ----------
        advertiser_id: int | str | Sequence[int | str]
            조회할 틱톡 광고 계정 ID. 단일 값 또는 배열을 입력할 수 있다.
        fields: Sequence[str]
            조회할 필드 목록. 생략 시 기본 `fields` 속성으로 조회한다.
        primary_status:  str | Sequence[str] | None
            조회할 틱톡 광고 상태. `primary_status` 속성의 키를 단일 값 또는 배열로 전달할 수 있다.

        Returns
        -------
        list[dict]
            틱톡 광고 객체 목록
        """
        return (self.request_each_pages(self.request_json_safe)
                .partial(fields=(list(fields) if fields is not None else self.fields))
                .expand(advertiser_id=advertiser_id, primary_status=primary_status)
                .all_pages(self.count_total, self.max_page_size, self.page_start)
                .run())

    def count_total(self, response: dict, **kwargs) -> int:
        from linkmerce.utils.nested import hier_get
        return hier_get(response, "data.page_info.total_number")

    def build_request_params(
            self,
            advertiser_id: int | str,
            fields: Sequence[str] = list(),
            primary_status: str | None = None,
            page: int = 1,
            page_size: int = 100,
            **kwargs
        ) -> dict:
        import json
        filtering = self.build_request_filter(primary_status)
        return {
            "advertiser_id": str(advertiser_id),
            "fields": json.dumps(fields),
            "page": page,
            "page_size": page_size,
            **({"filtering": filtering} if (filtering) else dict()),
        }

    def build_request_filter(self, primary_status: str | None = None, **kwargs) -> str | None:
        filtering = None
        if primary_status is not None:
            filtering = {"primary_status": primary_status}

        if filtering is not None:
            import json
            return json.dumps(filtering)
        return None

    @property
    def primary_status(self) -> dict[str, str]:
        """틱톡 광고 상태 코드와 영어 설명 매핑을 반환한다.
        - https://business-api.tiktok.com/portal/docs/enumerations-appendix/v1.3#anchor-2-26
        """
        return {
            "STATUS_DELETE": "Deleted",
            "STATUS_DELIVERY_OK": "Advertising in progress",
            "STATUS_DISABLE": "Suspended",
            "STATUS_NOT_DELIVERY": "Advertising not in delivery",
            "STATUS_TIME_DONE": "Completed",
            "STATUS_RF_CLOSED": "R&F ad group closed",
            "STATUS_FROZEN": "R&F ad group frozen",
            "STATUS_ALL": "All statuses (including 'Deleted')",
            "STATUS_NOT_DELETE": "All statuses (excluding 'Deleted')"
        }


class Campaign(_AdObjects):
    """틱톡 캠페인 목록을 조회하는 클래스.

    - **API**: https://business-api.tiktok.com/open_api/v1.3/campaign/get/
    - **Docs**: https://business-api.tiktok.com/portal/docs/get-campaigns/v1.3
    - **Referer**: https://ads.tiktok.com/i18n/manage/campaign?aadvid={advertiser_id}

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

    path = "/campaign/get/"
    fields = [
        "advertiser_id", "campaign_id", "campaign_name", "create_time", "modify_time",
        "objective_type", "campaign_automation_type", "operation_status", "secondary_status",
        "budget"
    ]


class Adgroup(_AdObjects):
    """틱톡 광고 그룹 목록을 조회하는 클래스.

    - **API**: https://business-api.tiktok.com/open_api/v1.3/adgroup/get/
    - **Docs**: https://business-api.tiktok.com/portal/docs/get-ad-groups/v1.3
    - **Referer**: https://ads.tiktok.com/i18n/manage/adgroup?aadvid={advertiser_id}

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

    path = "/adgroup/get/"
    fields = [
        "advertiser_id", "campaign_id", "adgroup_id", "adgroup_name",
        "create_time", "modify_time", "shopping_ads_type", "product_source",
        "promotion_type", "optimization_event", "optimization_goal",
        "operation_status", "secondary_status"
    ]


class Ad(_AdObjects):
    """틱톡 광고 목록을 페이지 단위로 조회하는 클래스.

    - **API**: https://business-api.tiktok.com/open_api/v1.3/ad/get/
    - **Docs**: https://business-api.tiktok.com/portal/docs/get-ads/v1.3
    - **Referer**: https://ads.tiktok.com/i18n/manage/creative?aadvid={advertiser_id}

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

    path = "/ad/get/"
    fields = [
        "advertiser_id", "campaign_id", "adgroup_id", "ad_id", "ad_name",
        "create_time", "modify_time", "operation_status", "secondary_status"
    ]
