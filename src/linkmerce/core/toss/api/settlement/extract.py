from __future__ import annotations

from linkmerce.core.toss.api import TossShoppingApi

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Literal
    import datetime as dt


class Settlement(TossShoppingApi):
    """토스쇼핑 정산 내역을 수집하는 클래스.

    - **Menu**: 정산 > 정산 내역
    - **API**: https://shopping-fep.toss.im/api/v3/shopping-fep/settlement-steps
    - **Docs**: https://shopping-docs.toss.im/dev/api-2/settlement#get-api-v3-shopping-fep-settlement-steps
    - **Referer**: https://shopping-seller.toss.im/settlement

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

    path = "/settlement-steps"
    date_format = "%Y-%m-%d"
    days_limit = 31
    default_options = {"CursorAll": {"request_delay": 0.3}}

    @TossShoppingApi.with_session
    @TossShoppingApi.with_token
    def extract(
            self,
            start_date: dt.date | str,
            end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
            date_type: str = "PAYOUT_DATE",
            **kwargs,
        ) -> list[dict]:
        """최대 31일 내 조회 기간에 대한 정산 내역을 수집해 JSON 형식으로 반환한다.

        Parameters
        ----------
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

        Returns
        -------
        list[dict]
            정산 내역
        """
        return (self.cursor_all(self.request_json, self.get_next_cursor)
                .run(
                    start_date = start_date,
                    end_date = (start_date if end_date == ":start_date:" else end_date),
                    date_type = date_type,
                ))

    def get_next_cursor(self, response: dict, **kwargs) -> str | None:
        data = response.get("success") or dict()
        if data.get("items"):
            return data.get("nextToken") or None

    def build_request_params(
            self,
            start_date: dt.date | str,
            end_date: dt.date | str,
            date_type: str = "PAYOUT_DATE",
            page_size: int = 100,
            next_cursor: str | None = None,
            **kwargs,
        ) -> dict:
        return {
            "fromDate": str(start_date),
            "toDate": str(end_date),
            "dateCondition": date_type,
            "size": page_size,
            **({"nextToken": next_cursor} if next_cursor else dict()),
        }

    @property
    def date_type(self) -> dict[str, str]:
        """정산 조회 기준 유형 코드와 한글명 매핑을 반환한다."""
        return {
            "PAYOUT_DATE": "정산지급일", "PAYOUT_BASE_DATE": "구매확정일", "TRANSACTION_DATE": "결제일",
            "DIFF_SETTLEMENT_PAYOUT_DATE": "차액정산지급일",
        }
