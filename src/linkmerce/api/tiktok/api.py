from __future__ import annotations

from typing import TYPE_CHECKING

from linkmerce.api.common import prepare_duckdb_extract, with_duckdb_connection

if TYPE_CHECKING:
    from typing import Literal, Sequence
    from linkmerce.api.common import DuckDBResult
    from linkmerce.common.load import DuckDBConnection
    import datetime as dt


@with_duckdb_connection(table="tiktok_campaign")
def campaign(
        access_token: str,
        advertiser_id: int | str | Sequence[int | str],
        fields: Sequence[str] | None = None,
        primary_status: str | Sequence[str] | None = None,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """틱톡 캠페인 목록을 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: tiktok_campaign`

    Parameters
    ----------
    access_token: str
        틱톡 비즈니스 API 액세스 토큰
    advertiser_id: int | str | Sequence[int | str]
        조회할 틱톡 광고 계정 ID. 단일 값 또는 배열을 입력할 수 있다.
    fields: Sequence[str] | None
        조회할 필드 목록. 생략 시 기본 `fields` 속성으로 조회한다.
    primary_status:  str | Sequence[str] | None
        조회할 틱톡 광고 상태. `primary_status` 속성의 키를 단일 값 또는 배열로 전달할 수 있다.
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        광고 계정별 요청 간 대기 시간(초). 기본값은 `0.3`
    progress: bool
        반복 요청 작업의 진행도를 출력할지 여부. 기본값은 `True`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    DuckDBResult | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.tiktok.api.ads.management.extract import Campaign
    from linkmerce.core.tiktok.api.ads.management.transform import Campaign as T
    return Campaign(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        configs = {"access_token": access_token},
        options = {
            "PaginateAll": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            },
            "RequestEachPages": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            },
        },
    )).extract(advertiser_id, fields, primary_status)


@with_duckdb_connection(table="tiktok_adgroup")
def adgroup(
        access_token: str,
        advertiser_id: int | str | Sequence[int | str],
        fields: Sequence[str] | None = None,
        primary_status: str | Sequence[str] | None = None,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """틱톡 광고 그룹 목록을 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: tiktok_adgroup`

    Parameters
    ----------
    access_token: str
        틱톡 비즈니스 API 액세스 토큰
    advertiser_id: int | str | Sequence[int | str]
        조회할 틱톡 광고 계정 ID. 단일 값 또는 배열을 입력할 수 있다.
    fields: Sequence[str] | None
        조회할 필드 목록. 생략 시 기본 `fields` 속성으로 조회한다.
    primary_status:  str | Sequence[str] | None
        조회할 틱톡 광고 상태. `primary_status` 속성의 키를 단일 값 또는 배열로 전달할 수 있다.
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        광고 계정별 요청 간 대기 시간(초). 기본값은 `0.3`
    progress: bool
        반복 요청 작업의 진행도를 출력할지 여부. 기본값은 `True`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    DuckDBResult | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.tiktok.api.ads.management.extract import Adgroup
    from linkmerce.core.tiktok.api.ads.management.transform import Adgroup as T
    return Adgroup(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        configs = {"access_token": access_token},
        options = {
            "PaginateAll": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            },
            "RequestEachPages": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            },
        },
    )).extract(advertiser_id, fields, primary_status)


@with_duckdb_connection(table="tiktok_ad")
def ad(
        access_token: str,
        advertiser_id: int | str | Sequence[int | str],
        fields: Sequence[str] | None = None,
        primary_status: str | Sequence[str] | None = None,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """틱톡 광고 목록을 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: tiktok_ad`

    Parameters
    ----------
    access_token: str
        틱톡 비즈니스 API 액세스 토큰
    advertiser_id: int | str | Sequence[int | str]
        조회할 틱톡 광고 계정 ID. 단일 값 또는 배열을 입력할 수 있다.
    fields: Sequence[str] | None
        조회할 필드 목록. 생략 시 기본 `fields` 속성으로 조회한다.
    primary_status:  str | Sequence[str] | None
        조회할 틱톡 광고 상태. `primary_status` 속성의 키를 단일 값 또는 배열로 전달할 수 있다.
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        광고 계정별 요청 간 대기 시간(초). 기본값은 `0.3`
    progress: bool
        반복 요청 작업의 진행도를 출력할지 여부. 기본값은 `True`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    DuckDBResult | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.tiktok.api.ads.management.extract import Ad
    from linkmerce.core.tiktok.api.ads.management.transform import Ad as T
    return Ad(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        configs = {"access_token": access_token},
        options = {
            "PaginateAll": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            },
            "RequestEachPages": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            },
        },
    )).extract(advertiser_id, fields, primary_status)


@with_duckdb_connection(table="tiktok_sync_report")
def sync_report(
        access_token: str,
        advertiser_id: int | str | Sequence[int | str],
        start_date: dt.date | str,
        end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
        dimensions: Sequence[str] | None = None,
        metrics: Sequence[str] | None = None,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """틱톡 실시간 광고 성과를 조회해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: tiktok_sync_report`

    Parameters
    ----------
    access_token: str
        틱톡 비즈니스 API 액세스 토큰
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
        조회할 광고 성과 지표 목록. 생략 시 Extractor의 기본 `metrics` 속성으로 조회한다.
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        페이지 및 광고 계정별 요청 간 대기 시간(초). 기본값은 `0.3`
    progress: bool
        페이지 순회 및 반복 요청 작업의 진행도를 출력할지 여부. 기본값은 `True`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    DuckDBResult | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.tiktok.api.ads.report.extract import SyncReport
    from linkmerce.core.tiktok.api.ads.report.transform import SyncReport as T
    return SyncReport(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        configs = {"access_token": access_token},
        options = {
            "PaginateAll": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            },
            "RequestEachPages": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            },
        },
    )).extract(advertiser_id, start_date, end_date, dimensions, metrics)


@with_duckdb_connection(table="tiktok_async_report")
def async_report(
        access_token: str,
        advertiser_id: int | str | Sequence[int | str],
        start_date: dt.date | str,
        end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
        dimensions: Sequence[str] | None = None,
        metrics: Sequence[str] | None = None,
        wait_seconds: int = 60,
        wait_interval: int = 1,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | dict[str, str] | list[dict[str, str]] | None:
    """틱톡 대용량 광고 보고서를 생성 및 다운로드해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: tiktok_async_report`

    Parameters
    ----------
    access_token: str
        틱톡 비즈니스 API 액세스 토큰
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
        조회할 광고 성과 지표 목록. 생략 시 Extractor의 기본 `metrics` 속성으로 조회한다.
    wait_seconds: int
        보고서 생성 완료를 기다리는 최대 시간(초). 기본값은 `60`
    wait_interval: int
        보고서 생성 완료 여부를 확인하는 조회 간격(초). 기본값은 `1`
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        광고 계정별 요청 간 대기 시간(초). 기본값은 `0.3`
    progress: bool
        반복 요청 작업의 진행도를 출력할지 여부. 기본값은 `True`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    DuckDBResult | dict[str, str] | list[dict[str, str]] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 다운로드 후 `{파일명: CSV 텍스트}` 구조의 원본 응답을 단일 값 또는 배열로 반환한다.
            - `"none"`: 모든 과정을 수행하고 `None`을 반환한다.
    """
    from linkmerce.core.tiktok.api.ads.report.extract import AsyncReport
    from linkmerce.core.tiktok.api.ads.report.transform import AsyncReport as T
    return AsyncReport(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        configs = {"access_token": access_token},
        options = {
            "RequestEach": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)},
            }
        },
    )).extract(advertiser_id, start_date, end_date, dimensions, metrics, wait_seconds, wait_interval)
