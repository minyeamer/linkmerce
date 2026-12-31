from __future__ import annotations

from linkmerce.core.toss.shopping import TossShopping

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Literal
    import datetime as dt


class Order(TossShopping):
    """토스쇼핑 주문 내역을 수집하는 클래스.

    - **Menu**: 주문 > 전체 주문 조회 > 특정 기간 조회
    - **API**: https://api-public.toss.im/api-public/v3/shopping-order/order/histories
    - **Referer**: https://shopping-seller.toss.im/orders/overview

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

    method = "POST"
    version = "v3"
    path = "/shopping-order/order/histories"
    date_format = "%Y-%m-%d"
    default_options = {"CursorAll": {"request_delay": 0.3}}

    @TossShopping.with_session
    def extract(
            self,
            start_date: dt.date | str,
            end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
            **kwargs,
        ) -> list[dict]:
        """조회 기간 내 주문 목록을 수집해 JSON 형식으로 반환한다.

        Parameters
        ----------
        start_date: dt.date | str
            조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
        end_date: dt.date | str
            조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
                - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)

        Returns
        -------
        list[dict]
            주문 목록
        """
        return (self.cursor_all(self.request_json, self.get_next_cursor)
                .run(
                    start_date = start_date,
                    end_date = (start_date if end_date == ":start_date:" else end_date),
                    merchant_id = self.merchant_id,
                ))

    def get_next_cursor(self, response: dict, **kwargs) -> str | None:
        from linkmerce.utils.nested import hier_get
        return hier_get(response, "success.paging.nextCursor") or None

    def build_request_json(
            self,
            start_date: dt.date | str,
            end_date: dt.date | str,
            page_size: int = 500,
            next_cursor: str | None = None,
            **kwargs
        ) -> dict:
        return {
            "pageType": "PERIOD_SEARCH",
            "masking": False,
            "startDate": str(start_date),
            "endDate": str(end_date),
            "pageSize": page_size,
            **({"cursor": next_cursor, "cursorDirection": "NEXT"} if next_cursor else dict()),
            "menuName": "shopping-seller-toss-im.전체주문조회.특정기간조회",
        }

    def build_request_headers(self, **kwargs):
        return self.get_request_headers() | {"referer": (self.origin + "/orders/overview")}
