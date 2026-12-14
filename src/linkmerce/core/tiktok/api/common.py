from __future__ import annotations

from linkmerce.common.extract import Extractor

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


class TikTokApi(Extractor):
    """틱톡 비즈니스 API 요청을 처리하는 공통 클래스.

    - **Docs**: https://business-api.tiktok.com/portal/docs/api-reference/v2.0

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값을 반드시 전달해야 한다.

    access_token: str
        틱톡 비즈니스 API 액세스 토큰
    """

    method = "GET"
    origin = "https://business-api.tiktok.com/open_api"
    version: str = "v2.0"
    path: str | None = None
    config_fields = ["access_token"]

    @property
    def url(self) -> str:
        return self.concat_path(self.origin, self.version, self.path)

    def set_request_headers(self, **kwargs):
        super().set_request_headers(headers={"Access-Token": self.get_config("access_token")})

    def request_json_safe(self, **kwargs) -> dict:
        response = super().request_json_safe(**kwargs)
        if self.is_valid_response(response):
            return response

    def is_valid_response(self, response: dict) -> bool:
        if isinstance(response, dict) and (response.get("code") not in (None, 0)):
            from linkmerce.common.exceptions import RequestError
            raise RequestError(
                f"TikTok API error {response['code']}: {response.get('message')} "
                f"(request_id={response.get('request_id')})"
            )
        if not isinstance(response, dict) or response.get("code") != 0:
            from linkmerce.common.exceptions import RequestError
            raise RequestError("Invalid TikTok API response.")
        return True


class TiktokApiTokenManager(Extractor):
    """틱톡 비즈니스 API 액세스 토큰 발급을 처리하는 클래스.

    - **API**: https://business-api.tiktok.com/open_api/v2.0/oauth2/access_token/
    - **Docs**: https://business-api.tiktok.com/portal/docs/obtain-an-advertiser-access-token/v2.0

    Attributes
    ----------
    app_id: str
        틱톡 앱 ID
    app_secret: str
        틱톡 앱 시크릿
    auth_code: str
        광고 계정 권한 승인 후 발급받은 인증 코드
    """

    origin = "https://business-api.tiktok.com/open_api"
    version: str = "v2.0"

    def extract(self, *args, **kwargs):
        """인증 코드로 액세스 토큰을 발급받으려면 `create_token` 메서드를 사용한다."""
        raise NotImplementedError("Use create_token instead.")

    @Extractor.with_session
    def create_token(
            self,
            app_id: str,
            app_secret: str,
            auth_code: str,
            save_to: str | Path | None = None,
        ) -> dict:
        """인증 코드로 틱톡 비즈니스 API 액세스 토큰을 발급받는다.

        Parameters
        ----------
        app_id: str
            틱톡 앱 ID
        app_secret: str
            틱톡 앱 시크릿
        auth_code: str
            광고 계정 권한 승인 후 발급받은 인증 코드
        save_to: str | Path | None
            OAuth 응답 결과를 저장할 JSON 파일 경로. 상위 경로가 없으면 자동 생성한다.

        Returns
        -------
        dict
            액세스 토큰을 포함한 틱톡 OAuth 응답
        """
        from pathlib import Path
        import json

        url = f"{self.origin}/{self.version}/oauth2/access_token/"
        body = {
            "app_id": app_id,
            "secret": app_secret,
            "auth_code": auth_code,
            "return_advertiser_ids": True,
        }
        headers = {"Content-Type": "application/json"}

        with self.request("POST", url, json=body, headers=headers) as response:
            response.raise_for_status()
            data: dict = json.loads(response.text)
            TikTokApi.is_valid_response(self, data)

        token_info = data.get("data")
        if not (isinstance(token_info, dict) and token_info.get("access_token")):
            from linkmerce.common.exceptions import RequestError
            raise RequestError("TikTok OAuth token response has invalid fields: access_token.")

        if save_to:
            file_path = save_to if isinstance(save_to, Path) else Path(save_to)
            file_path.parent.mkdir(parents=True, exist_ok=True)
            with open(file_path, "w", encoding="utf-8") as file:
                json.dump(token_info, file, indent=2, ensure_ascii=False, default=str)

        return token_info
