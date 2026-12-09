from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Callable, Literal
    from linkmerce.utils.nested import KeyPath
    from pendulum.tz.timezone import Timezone, FixedTimezone
    import pendulum


def in_timezone(
        datetime: pendulum.DateTime,
        tz: str | Timezone | FixedTimezone | Literal["KST"] | None = "KST",
        add: dict | None = None,
        subtract: dict | None = None,
        subdays: int | None = None,
    ) -> pendulum.DateTime:
    """`pendulum.DateTime` 객체의 시간대를 지정하고, `delta`를 더하거나 빼는 연산을 한다.

    별도로 시간대를 지정하지 않았다면 기본으로 한국표준시(KST)를 설정한다.
    """
    from linkmerce.utils.date import in_timezone
    tz = ":default:" if tz == "KST" else tz
    return in_timezone(datetime, tz, add, subtract, subdays)


def today(
        tz: str | Timezone | FixedTimezone | Literal["KST"] | None = "KST",
        add: dict | None = None,
        subtract: dict | None = None,
        subdays: int | None = None,
    ) -> pendulum.DateTime:
    import pendulum
    return in_timezone(pendulum.DateTime.today(), tz, add, subtract, subdays)


def get_datetime(
        kwargs: dict,
        add: dict | None = None,
        subtract: dict | None = None,
        subdays: int | None = None,
        tz: str | Timezone | FixedTimezone | Literal["KST"] | None = "KST",
    ) -> pendulum.DateTime:
    """키워드 인자에서 `data_interval_end` 값을 추출하고, 시간대 적용 및 `delta` 연산한 결과를 반환한다."""
    return in_timezone(kwargs["data_interval_end"], tz, add, subtract, subdays)


def format_datetime(
        kwargs: dict,
        fmt: str = "YYYY-MM-DD",
        locale: str = "ko",
        add: dict | None = None,
        subtract: dict | None = None,
        subdays: int | None = None,
        tz: str | Timezone | FixedTimezone | Literal["KST"] | None = "KST",
    ) -> str:
    """키워드 인자에서 `data_interval_end` 값을 추출하고, `fmt` 형식의 문자열로 변환한다."""
    return in_timezone(kwargs["data_interval_end"], tz, add, subtract, subdays).format(fmt, locale)


def read_config(
        key_path: KeyPath | None = None,
        format: Literal["auto", "json", "yaml"] = "auto",
        credentials: bool | Literal["expand"] = False,
        tables: bool = False,
        sheets: bool = False,
        service_account: bool = False,
        skip_subpath: bool = False,
    ) -> dict:
    """Airflow 전역 변수 경로가 가리키는 설정 파일을 읽는다. Airflow에 다음 변수들이 추가되어야 한다.
    - `config`, `credentials`, `cookies`, `schemas`, `service_account`

    Args:
        `key_path`: 설정 파일 내 하위 설정 경로. (딕셔너리 키)
        `format`: 설정 파일 형식. (`json`, `yaml`)
        `credentials`: 인증 정보 파일 포함 여부. (`expand` = 결과 딕셔너리에 인증 정보를 `update`로 추가)
        `tables`: 테이블 설정 포함 여부.
        `sheets`: 구글 시트 데이터 포함 여부.
        `service_account`: GCP 서비스 계정 포함 여부.
        `skip_subpath`: 인증 정보의 `Path()` 참조를 파일 내용으로 치환하지 않고 유지할지 여부."""
    from airflow.sdk import Variable
    from linkmerce.api.config import read_config as read

    config = read(
        file_path = Variable.get("config"),
        key_path = key_path,
        format = format,
        credentials_path = (Variable.get("credentials") if credentials else None),
        service_account = (Variable.get("service_account") if sheets or service_account else None),
        path_strings = ({"$cookies": Variable.get("cookies")} if credentials else None),
        skip_subpath = skip_subpath,
        read_google_sheets = sheets,
    )

    if (not credentials) and ("credentials" in config):
        config.pop("credentials")
    elif credentials == "expand":
        config.update(config.get("credentials", dict()))

    if (not tables) and ("tables" in config):
        config.pop("tables")
    if (not sheets) and ("sheets" in config):
        config.pop("sheets")

    if (not service_account) and ("service_account" in config):
        config.pop("service_account")
    elif service_account and ("service_account" not in config):
        config["service_account"] = Variable.get("service_account")

    return config


def read_credentials(
        key_path: KeyPath | None = None,
        format: Literal["auto", "json", "yaml"] = "auto",
        path_strings: dict[str, str] | None = None,
        skip_subpath: bool = False,
    ) -> dict | list:
    """인증 정보 파일을 읽고 `Path()` 참조를 실제 파일 내용으로 치환한다."""
    from airflow.sdk import Variable
    from linkmerce.api.config import read_credentials as read
    return read(
        file_path = Variable.get("credentials"),
        key_path = key_path,
        format = format,
        path_strings = ((path_strings or dict()) | {"$cookies": Variable.get("cookies")}),
        skip_subpath = skip_subpath,
    )


def read_cookies(
        cookie_path: str,
        map_index: str,
        key_path: KeyPath | None = None,
        format: Literal["auto", "json", "yaml"] = "auto",
        is_valid: Callable[[dict], bool] | None = None,
    ) -> dict | list:
    """유효한 인증 정보에 해당하는 쿠키 파일 내용을 읽어 반환한다."""
    from airflow.sdk import Variable
    from pathlib import Path
    cookie_dir = Path(Variable.get("cookies")) / (cookie_path or str())
    credentials = read_config(key_path, format, credentials=True, skip_subpath=True)["credentials"]

    def map_cookies(info: dict) -> dict:
        index = info[map_index]
        cookies = (cookie_dir / str(index)).read_text(encoding="utf-8").strip()
        return {map_index: index, "cookies": cookies}

    if isinstance(credentials, list):
        return [map_cookies(info) for info in credentials if (is_valid is None) or is_valid(info)]
    elif (is_valid is None) or is_valid(credentials):
        return map_cookies(credentials)
    raise ValueError("No valid credentials found in config.")


def split_by_credentials(credentials: list[dict], shuffle: bool = False, **kwargs: list) -> list[dict]:
    """각각의 인증 정보 목록에 키워드 인자의 값을 균등 분배한다."""
    from linkmerce.api.config import split_by_credentials
    return split_by_credentials(credentials, shuffle, **kwargs)


def get_slack_file_text(
        slack_conn_id: str,
        channel_id: str,
        file_name: str,
        start_datetime: pendulum.DateTime,
        end_datetime: pendulum.DateTime,
        limit: int = 30,
    ) -> str:
    """Slack 채널에서 가장 최근에 전송된 `file_name` 명칭의 파일 내용을 가져온다."""
    from airflow.providers.slack.hooks.slack import SlackHook
    import requests

    slack_hook = SlackHook(slack_conn_id=slack_conn_id)
    token = slack_hook.get_conn().token

    oldest, latest = start_datetime.timestamp(), end_datetime.timestamp()
    cursor = None
    while True:
        params = {"channel": channel_id, "oldest": str(oldest), "latest": str(latest), "limit": limit}
        if cursor:
            params["cursor"] = cursor
        result = slack_hook.client.conversations_history(**params)
        for message in result.get("messages") or list():
            if not oldest <= float(message["ts"]) < latest:
                continue
            for file in (message.get("files") or list()):
                if not isinstance(file, dict):
                    continue
                url = file.get("url_private_download") or file.get("url_private")
                name = file.get("name") or file.get("title") or str()
                if not oldest <= float(file.get("created", message["ts"])) < latest:
                    continue

                if url and (name == file_name):
                    with requests.get(
                        url,
                        headers = {"Authorization": f"Bearer {token}"},
                        timeout = 30,
                    ) as response:
                        response.raise_for_status()
                        return response.text.strip()
        cursor = (result.get("response_metadata") or dict()).get("next_cursor")
        if not cursor:
            break

    from linkmerce.common.exceptions import AuthenticationError
    raise AuthenticationError(f"No message found containing the filename {file_name}.")
