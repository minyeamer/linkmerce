from __future__ import annotations

from linkmerce.core.toss.api import TossShoppingApi

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Literal
    import datetime as dt


class Order(TossShoppingApi):
    """토스쇼핑 주문 내역을 수집하는 클래스.

    - **Menu**: 주문 > 전체 주문 조회 > 특정 기간 조회
    - **API**: https://shopping-fep.toss.im/api/v3/shopping-fep/orders/v2
    - **Docs**: https://shopping-docs.toss.im/dev/api-2/order#get-api-v3-shopping-fep-orders-v2
    - **Referer**: https://shopping-seller.toss.im/orders/overview

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key

    **NOTE** 인스턴스 생성 시 `options` 인자로 `CursorAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
    """

    path = "/orders/v2"
    date_format = "%Y-%m-%d"
    days_limit = 31
    default_options = {"CursorAll": {"request_delay": 0.3}}

    @TossShoppingApi.with_session
    @TossShoppingApi.with_token
    def extract(
            self,
            start_date: dt.date | str,
            end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
            status: str | None = None,
            **kwargs,
        ) -> list[dict]:
        """최대 31일 내 조회 기간에 대한 주문 목록을 수집해 JSON 형식으로 반환한다.

        Parameters
        ----------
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

        Returns
        -------
        list[dict]
            주문 목록
        """
        return (self.cursor_all(self.request_json, self.get_next_cursor)
                .run(
                    start_date = start_date,
                    end_date = (start_date if end_date == ":start_date:" else end_date),
                    status = status,
                ))

    def get_next_cursor(self, response: dict, **kwargs) -> str | None:
        return (response.get("success") or dict()).get("nextCursor") or None

    def build_request_params(
            self,
            start_date: dt.date | str,
            end_date: dt.date | str,
            status: str | None = None,
            page_size: int = 50,
            next_cursor: str | None = None,
            **kwargs
        ) -> dict:
        return {
            "startDate": str(start_date),
            "endDate": str(end_date),
            "limit": page_size,
            **({"status": status} if status else dict()),
            **({"nextCursor": next_cursor} if next_cursor else dict()),
        }

    @property
    def status(self) -> dict[str, str]:
        """주문상태 유형 코드와 한글명 매핑을 반환한다."""
        return {
            "PAID": "결제완료", "CANCELED_PAYMENT": "결제취소", "PREPARING_PRODUCT": "상품준비중",
            "DELIVERING": "배송중", "DELIVERED": "배송완료", "CONFIRMED_ORDER": "구매확정",
        }
