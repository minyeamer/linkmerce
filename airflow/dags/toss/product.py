"""
# 토스쇼핑 상품 및 옵션 ETL 파이프라인

## 인증(Credentials)
토스쇼핑 API 인증 키(Access Key, Secret Key)가 필요하다.

## 추출(Extract)
토스쇼핑 상점별 상품 목록, 상품 상세 정보 및 상품 옵션 그룹을 수집한다.

## 변환(Transform)
JSON 형식의 응답 본문을 파싱하여 상품, 옵션 정보를 각각의 DuckDB 테이블에 적재하고,
상품/옵션 목록과 상세 정보를 병합하여 확장된 상품, 옵션 테이블을 생성한다.

## 적재(Load)
각각의 상품, 옵션 테이블을 기존 BigQuery/Postgres 테이블과 MERGE 문으로 병합해 최신 데이터를 덮어쓴다.
"""

from airflow.sdk import DAG, task
from datetime import timedelta
import pendulum


with DAG(
    dag_id = "toss_product",
    schedule = "40 22 * * 1-5",
    start_date = pendulum.datetime(2026, 12, 29, tz="Asia/Seoul"),
    dagrun_timeout = timedelta(minutes=10),
    catchup = False,
    doc_md = __doc__,
    tags = [
        "priority:low", "platform:toss-api", "objective:product", "credentials:api-key",
        "schedule:weekdays", "time:night", "write:merge"
    ],
) as dag:

    PATH = "toss.api.product"

    @task(task_id="read_configs", retries=3, retry_delay=timedelta(minutes=1))
    def read_configs() -> dict:
        from airflow_utils import read_config
        return read_config(PATH, tables=True)

    @task(task_id="read_credentials", retries=3, retry_delay=timedelta(minutes=1))
    def read_credentials() -> list:
        from airflow_utils import read_config
        return read_config(PATH, credentials=True)["credentials"]


    @task(task_id="etl_toss_product", map_index_template="{{ credentials['merchant_id'] }}")
    def etl_toss_product(credentials: dict, configs: dict, **kwargs) -> dict:
        return main(**credentials, **configs)

    def main(
            access_key: str,
            secret_key: str,
            merchant_id: int | str,
            tables: dict[str, str],
            merge: dict[str, dict],
            **kwargs
        ) -> dict:
        from linkmerce.common.load import DuckDBConnection
        from linkmerce.api.toss.api import product_option
        from dual_load import merge_table_from_duckdb
        sources = {
            "product": "toss_product_extended",
            "item": "toss_item_extended",
        }

        with DuckDBConnection(tzinfo="Asia/Seoul") as conn:
            product_option(
                access_key = access_key,
                secret_key = secret_key,
                merchant_id = merchant_id,
                connection = conn,
                progress = False,
                return_type = "none",
            )

            return {
                "params": {
                    "merchant_id": merchant_id,
                },
                "results": {
                    "product": merge_table_from_duckdb(
                        connection = conn,
                        source_table = sources["product"],
                        target_table = tables["product"],
                        **merge["product"],
                    ),
                    "item": merge_table_from_duckdb(
                        connection = conn,
                        source_table = sources["item"],
                        target_table = tables["item"],
                        **merge["item"],
                    ),
                }
            }


    (etl_toss_product
        .partial(configs=read_configs())
        .expand(credentials=read_credentials()))
