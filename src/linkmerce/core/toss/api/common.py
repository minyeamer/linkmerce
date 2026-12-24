from __future__ import annotations

from linkmerce.common.extract import Extractor
from functools import wraps


class TossShoppingApi(Extractor):
    """토스쇼핑 API 요청을 처리하는 공통 클래스.

    - **API**: https://shopping-fep.toss.im/api/v3/shopping-fep
    - **Docs**: https://shopping-docs.toss.im/dev

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key
    """

    method: str = "GET"
    origin: str = "https://shopping-fep.toss.im/api/v3/shopping-fep"
    path: str | None = None
    config_fields = ["access_key", "secret_key"]
    access_token: str = str()

    @property
    def url(self) -> str:
        return self.concat_path(self.origin, self.path)

    def with_token(func):
        """API 요청 전에 액세스 토큰을 발급받는 데코레이터."""
        @wraps(func)
        def wrapper(self: TossShoppingApi, *args, **kwargs):
            self.set_access_token(**self.get_access_token())
            return func(self, *args, **kwargs)
        return wrapper

    def get_access_token(self) -> dict:
        """Client Credentials grant type으로 액세스 토큰을 발급받는다.
        - https://shopping-docs.toss.im/dev/api-2/auth
        """
        url = "https://oauth2.cert.toss.im/token"
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json; charset=UTF-8",
        }
        body = {
            "grant_type": "client_credentials",
            "client_id": self.get_config("access_key"),
            "client_secret": self.get_config("secret_key"),
            "scope": "toss-shopping-fep:write",
        }
        with self.request("POST", url, headers=headers, data=body) as response:
            response.raise_for_status()
            return response.json()

    def set_access_token(self, access_token: str, **kwargs):
        """액세스 토큰 요청 결과로부터 생성된 토큰 값을 꺼내 클래스 변수에 할당한다."""
        self.access_token = access_token

    def set_request_headers(self, **kwargs):
        super().set_request_headers(headers={
            "Accept": "*/*",
            "Host": "shopping-fep.toss.im",
        })

    def build_request_headers(self, **kwargs) -> dict[str, str]:
        return self.get_request_headers() | {"Authorization": f"Bearer {self.access_token}"}
