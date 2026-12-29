from __future__ import annotations

from linkmerce.common.extract import Extractor


class TossShopping(Extractor):
    """토스쇼핑 로그인 쿠키를 가지고 데이터를 조회하는 공통 클래스.

    - **URL**: https://shopping-seller.toss.im/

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

    method: str | None = None
    origin = "https://shopping-seller.toss.im"
    api_url = "https://api-public.toss.im"
    version: str = "v3"
    path: str | None = None
    config_fields = ["merchant_id", "merchant_uid"]

    @property
    def url(self) -> str:
        return self.concat_path(self.api_url, "api-public", self.version, self.path)

    @property
    def merchant_id(self) -> int | str:
        return self.get_config("merchant_id")

    def post_init(self, **kwargs):
        self.require_cookies()

    def set_request_headers(self, **kwargs):
        super().set_request_headers(
            contents = "json",
            host = self.api_url,
            origin = self.origin,
            **(kwargs | {
                "x-merchant-id": str(self.merchant_id),
                "x-merchant-user-id": str(self.get_config("merchant_uid")),
                "x-toss-frontend-service": "shopping-seller-toss-im"
            }),
        )
