"""
# 토스쇼핑 주문 내역 ETL 파이프라인

## 인증(Credentials)
토스쇼핑 로그인 쿠키와 상점 ID 및 계정 ID가 필요하다.

## 추출(Extract)
실행 시점(data_interval_end)에서 30일 전부터 실행일까지를 조회 기간으로 하여
토스쇼핑 주문 내역을 수집한다.

## 변환(Transform)
JSON 형식의 주문 내역으로부터 주문 정보, 주문 옵션 정보를 분리해
각각의 DuckDB 테이블에 적재한다.

## 적재(Load)
- 데이터를 BigQuery/Postgres 테이블과 MERGE 문으로 병합해 최신 데이터를 덮어쓴다.
- 수집한 주문 내역의 주문일 파티션 범위를 바탕으로 후속 dbt 모델을 실행한다.
"""

from airflow.sdk import DAG, task
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.models.taskinstance import TaskInstance
from cosmos import DbtTaskGroup
from datetime import timedelta
import pendulum


with DAG(
    dag_id = "toss_order",
    schedule = None,
    start_date = pendulum.datetime(2026, 12, 29, tz="Asia/Seoul"),
    dagrun_timeout = timedelta(minutes=10),
    max_active_runs = 1,
    catchup = False,
    doc_md = __doc__,
    tags = [
        "priority:high", "platform:toss", "objective:sales", "objective:product",
        "credentials:cookies", "schedule:none", "write:merge", "plugin:dbt"
    ],
) as dag:

    PATH = "toss.shopping.order"

    @task(task_id="read_configs", retries=3, retry_delay=timedelta(minutes=1))
    def read_configs() -> dict:
        from airflow_utils import read_config
        return read_config(PATH, tables=True)

    @task(task_id="read_credentials", retries=3, retry_delay=timedelta(minutes=1))
    def read_credentials() -> list:
        from airflow_utils import read_config
        return read_config(PATH, credentials=True)["credentials"]


    @task(task_id="etl_toss_order", map_index_template="{{ credentials['merchant_id'] }}")
    def etl_toss_order(credentials: dict, configs: dict, **kwargs) -> dict:
        from airflow_utils import format_datetime
        start_date = format_datetime(kwargs, subdays=30)
        end_date = format_datetime(kwargs)
        return main(**credentials, start_date=start_date, end_date=end_date, **configs)

    def main(
            cookies: str,
            merchant_id: int | str,
            merchant_uid: int | str,
            start_date: str,
            end_date: str,
            tables: dict[str, str],
            merge: dict[str, dict],
            **kwargs,
        ) -> dict:
        from linkmerce.common.load import DuckDBConnection
        from linkmerce.api.toss.shopping import order
        from dual_load import merge_table_from_duckdb
        sources = {"order": "toss_order", "item": "toss_order_item"}

        with DuckDBConnection(tzinfo="Asia/Seoul") as conn:
            order(
                cookies = cookies,
                merchant_id = merchant_id,
                merchant_uid = merchant_uid,
                start_date = start_date,
                end_date = end_date,
                connection = conn,
                return_type = "none",
            )

            partitions = conn.unique(sources["order"], "DATE(order_dt)")

            return {
                "context": {
                    "partitions": sorted(map(str, partitions)),
                },
                "params": {
                    "merchant_id": merchant_id,
                    "start_date": start_date,
                    "end_date": end_date,
                },
                "results": {
                    "order": merge_table_from_duckdb(
                        connection = conn,
                        source_table = sources["order"],
                        target_table = tables["order"],
                        **merge["order"],
                        where_clause = conn.expr_datetime_range("T.order_dt", partitions),
                        execute = bool(partitions),
                    ),
                    "item": merge_table_from_duckdb(
                        connection = conn,
                        source_table = sources["item"],
                        target_table = tables["item"],
                        **merge["item"],
                    ),
                }
            }


    @task(task_id="generate_dbt_date_range", trigger_rule="all_done")
    def generate_dbt_date_range(results: list[dict]) -> dict:
        from dbt_cosmos import generate_dbt_date_range as generate
        return generate(results, "context.partitions")


    @task.short_circuit(task_id="prepare_dbt_run", ignore_downstream_trigger_rules=False)
    def prepare_dbt_run(ti: TaskInstance, **kwargs) -> bool:
        date_range = ti.xcom_pull(task_ids="generate_dbt_date_range")
        if isinstance(date_range, dict):
            return bool(date_range.get("ds_start_date") and date_range.get("ds_end_date"))
        return False


    def dbt_bigquery_toss_order_group() -> DbtTaskGroup:
        from dbt_cosmos import dynamic_mapping_dbt_bigquery
        return dynamic_mapping_dbt_bigquery(
            group_id = "dbt_bigquery_toss_order",
            selector = "toss_order",
            ds_task_id = "generate_dbt_date_range",
        )


    @task(task_id="finalize_dag_run", trigger_rule="all_done")
    def finalize_dag_run(ti: RuntimeTaskInstance):
        from dbt_cosmos import raise_on_failure
        raise_on_failure(ti)


    etl_results = (etl_toss_order
        .partial(configs=read_configs())
        .expand(credentials=read_credentials()))

    dbt_date_range = generate_dbt_date_range(etl_results)
    dbt_run = dbt_bigquery_toss_order_group()

    dbt_date_range >> prepare_dbt_run() >> dbt_run >> finalize_dag_run()
