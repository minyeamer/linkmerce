from __future__ import annotations

from linkmerce.api.common import prepare_duckdb_extract, with_duckdb_connection

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Literal, Sequence
    from linkmerce.api.common import DuckDBResult
    from linkmerce.common.load import DuckDBConnection
    from linkmerce.core.toss.shopping.ads.extract import AdTarget, ReportOptions
    import datetime as dt


def _get_header_values(merchant_id: str, merchant_uid: str) -> dict:
    """토스쇼핑 요청 헤더에 포함될 값을 구성한다."""
    return {"merchant_id": merchant_id, "merchant_uid": merchant_uid}


@with_duckdb_connection(tables={"order": "toss_order", "item": "toss_order_item"})
def order(
        cookies: str,
        merchant_id: int | str,
        merchant_uid: int | str,
        start_date: dt.date | str,
        end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 0.3,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> dict[str, DuckDBResult] | list[dict] | None:
    """토스쇼핑 주문 내역을 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Tables** ( *table_key: table_name (description)* ):
        1. `order: toss_order` (주문 정보)
        2. `option: toss_order_item` (주문 옵션 정보)

    Parameters
    ----------
    cookies: str
        토스쇼핑 로그인 쿠키 문자열
    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID
    start_date: dt.date | str
        조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
    end_date: dt.date | str
        조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
            - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    dict[str, DuckDBResult] | list[dict] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 모든 테이블 조회 결과를 `{table_key: list[tuple]}` 구조로 반환한다.
            - `"json"`: 모든 테이블 조회 결과를 `{table_key: list[dict]}` 구조로 반환한다. (기본값)
            - `"parquet"`: 모든 테이블 조회 결과를 `{table_key: Parquet 바이너리}` 구조로 반환한다.
            - `"raw"`: 데이터 수집 후 `list[dict]` 형식의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행한 후 `None`을 반환한다.
    """
    from linkmerce.core.toss.shopping.order.extract import Order
    from linkmerce.core.toss.shopping.order.transform import Order as T
    return Order(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        cookies = cookies,
        configs = _get_header_values(merchant_id, merchant_uid),
        options = {"CursorAll": {"request_delay": request_delay}},
    )).extract(start_date, end_date)


@with_duckdb_connection(table="toss_campaign")
def campaign(
        cookies: str,
        merchant_id: int | str,
        merchant_uid: int | str,
        start_date: dt.date | str | Literal[":last_7_days:"] = ":last_7_days:",
        end_date: dt.date | str | Literal[":last_7_days:", ":start_date:"] = ":last_7_days:",
        is_deleted: bool = False,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 1.1,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """토스쇼핑 캠페인 데이터를 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: toss_campaign`

    Parameters
    ----------
    cookies: str
        토스쇼핑 로그인 쿠키 문자열
    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID
    start_date: dt.date | str
        조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
    end_date: dt.date | str
        조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
            - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
    is_deleted: bool
        삭제된 캠페인 조회 여부
            - `True`: 삭제된 캠페인만 조회
            - `False`: 삭제되지 않은 캠페인 조회 (기본값)
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        페이지 요청 간 대기 시간. 기본값은 `1.1`
    progress: bool
        페이지 순회 작업의 진행도 출력 여부. 기본값은 `True`
    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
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
    from linkmerce.core.toss.shopping.ads.extract import Campaign
    from linkmerce.core.toss.shopping.ads.transform import Campaign as T
    return Campaign(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        cookies = cookies,
        configs = _get_header_values(merchant_id, merchant_uid),
        options = {
            "PaginateAll": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}
            }
        },
    )).extract(start_date, end_date, is_deleted)


@with_duckdb_connection(table="toss_ad_set")
def ad_set(
        cookies: str,
        merchant_id: int | str,
        merchant_uid: int | str,
        campaign_id: int | str | Sequence[int | str],
        start_date: dt.date | str | Literal[":last_7_days:"] = ":last_7_days:",
        end_date: dt.date | str | Literal[":last_7_days:", ":start_date:"] = ":last_7_days:",
        is_deleted: bool = False,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 1,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """토스쇼핑 광고세트 데이터를 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: toss_ad_set`

    Parameters
    ----------
    cookies: str
        토스쇼핑 로그인 쿠키 문자열
    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID
    campaign_id: int | str | Sequence[int | str]
        캠페인 ID. 단일 값 또는 배열
    start_date: dt.date | str
        조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
    end_date: dt.date | str
        조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
            - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
    is_deleted: bool
        삭제된 광고세트 조회 여부
            - `True`: 삭제된 광고세트만 조회
            - `False`: 삭제되지 않은 광고세트 조회 (기본값)
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        페이지 및 캠페인별 요청 간 대기 시간(초). 기본값은 `1`
    progress: bool
        반복 요청 작업의 진행도 출력 여부. 기본값은 `True`
    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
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
    from linkmerce.core.toss.shopping.ads.extract import AdSet
    from linkmerce.core.toss.shopping.ads.transform import AdSet as T
    return AdSet(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        cookies = cookies,
        configs = _get_header_values(merchant_id, merchant_uid),
        options = {
            "PaginateAll": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}},
            "RequestEachPages": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}},
        },
    )).extract(campaign_id, start_date, end_date, is_deleted)


@with_duckdb_connection(table="toss_ad")
def ad(
        cookies: str,
        merchant_id: int | str,
        merchant_uid: int | str,
        ad_target: AdTarget | Sequence[AdTarget],
        start_date: dt.date | str | Literal[":last_7_days:"] = ":last_7_days:",
        end_date: dt.date | str | Literal[":last_7_days:", ":start_date:"] = ":last_7_days:",
        is_deleted: bool = False,
        *,
        connection: DuckDBConnection | None = None,
        request_delay: float | int | tuple[int, int] = 1,
        progress: bool = True,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> DuckDBResult | list[dict] | None:
    """토스쇼핑 광고 데이터를 수집해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: toss_ad`

    Parameters
    ----------
    cookies: str
        토스쇼핑 로그인 쿠키 문자열
    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID
    ad_target: dict | Sequence[dict]
        캠페인 ID 및 광고세트 ID 조합. 단일 딕셔너리 또는 배열
            - `campaign_id`: _int | str_, 캠페인 ID
            - `ad_set_id`: _int | str_, 광고세트 ID
    start_date: dt.date | str
        조회 시작일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
    end_date: dt.date | str
        조회 종료일. `dt.date` 객체 또는 `"YYYY-MM-DD"` 형식의 문자열을 입력한다.
            - `":start_date:"`: `start_date`와 동일한 날짜 (기본값)
    is_deleted: bool
        삭제된 광고 조회 여부
            - `True`: 삭제된 광고만 조회
            - `False`: 삭제되지 않은 광고 조회 (기본값)
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        페이지 및 광고세트별 요청 간 대기 시간(초). 기본값은 `1`
    progress: bool
        반복 요청 작업의 진행도 출력 여부. 기본값은 `True`
    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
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
    from linkmerce.core.toss.shopping.ads.extract import Ad
    from linkmerce.core.toss.shopping.ads.transform import Ad as T
    return Ad(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        cookies = cookies,
        configs = _get_header_values(merchant_id, merchant_uid),
        options = {
            "PaginateAll": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}},
            "RequestEachPages": {
                "request_delay": request_delay,
                "tqdm_options": {"disable": (not progress)}},
        },
    )).extract(ad_target, start_date, end_date, is_deleted)


@with_duckdb_connection(table="toss_adreport")
def performance_report(
        cookies: str,
        merchant_id: int | str,
        merchant_uid: int | str,
        report_name: str,
        start_date: dt.date | str,
        end_date: dt.date | str | Literal[":start_date:"] = ":start_date:",
        dimensions: Sequence[str] | None = None,
        metrics: Sequence[str] | None = None,
        report_options: ReportOptions | None = None,
        *,
        connection: DuckDBConnection | None = None,
        return_type: Literal["csv", "json", "parquet", "raw", "none"] = "json",
        extract_options: dict | None = None,
        transform_options: dict | None = None,
    ) -> dict[str, DuckDBResult] | dict[str, bytes] | None:
    """토스쇼핑 광고 성과 보고서를 생성 및 다운로드해 DuckDB 테이블에 변환 및 적재한다.

    **Table** ( *table_key: table_name* ):
        `table: toss_adreport`

    Parameters
    ----------
    cookies: str
        토스쇼핑 로그인 쿠키 문자열
    merchant_id: int | str
        토스쇼핑 상점 ID
    merchant_uid: int | str
        토스쇼핑 계정 ID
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
    connection: DuckDBConnection | None
        사용할 DuckDB 연결. 생략하면 실행 중 임시 연결을 생성하고 실행 종료 후 닫는다.
    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
    return_type: str
        반환 형식. **Returns** 문단을 참고한다.
    extract_options: dict | None
        `Extractor` 초기화 옵션
    transform_options: dict | None
        `Transformer` 초기화 옵션

    Returns
    -------
    dict[str, DuckDBResult] | dict[str, bytes] | None
        `return_type`에 따라 다음 형식 중 하나로 결과를 반환한다.
            - `"csv"`: 테이블 조회 결과를 CSV 형식의 `list[tuple]`로 반환한다.
            - `"json"`: 테이블 조회 결과를 JSON 형식의 `list[dict]`로 반환한다. (기본값)
            - `"parquet"`: 테이블 조회 결과를 Parquet 바이너리로 반환한다.
            - `"raw"`: 데이터 다운로드 후 `{파일명: 엑셀 바이너리}` 구조의 원본 응답을 반환한다.
            - `"none"`: 모든 과정을 수행한 후 `None`을 반환한다.
    """
    from linkmerce.core.toss.shopping.ads.extract import PerformanceReport
    from linkmerce.core.toss.shopping.ads.transform import PerformanceReport as T
    return PerformanceReport(**prepare_duckdb_extract(
        T, connection, extract_options, transform_options, return_type,
        cookies = cookies,
        configs = _get_header_values(merchant_id, merchant_uid),
    )).extract(report_name, start_date, end_date, dimensions, metrics, report_options)
