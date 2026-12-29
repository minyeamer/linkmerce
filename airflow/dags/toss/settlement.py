"""
# 토스쇼핑 정산 내역 ETL 파이프라인

## 인증(Credentials)
토스쇼핑 API 인증 키(Access Key, Secret Key)가 필요하다.

## 추출(Extract)
실행 시점(data_interval_end)에서 1일 전을 정산지급일 기준으로 하여 토스쇼핑 정산 내역을 수집한다.

## 변환(Transform)
JSON 형식의 응답 본문을 파싱하여 DuckDB 테이블에 적재한다.

## 적재(Load)
- 데이터를 BigQuery/Postgres 테이블의 끝에 추가한다.
- 수집한 정산 내역의 결제일 파티션 범위를 바탕으로 후속 dbt 모델을 실행한다.
"""

from airflow.sdk import DAG, task
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.models.taskinstance import TaskInstance
from cosmos import DbtTaskGroup
from datetime import timedelta
import pendulum


with DAG(
    dag_id = "toss_settlement",
    schedule = "50 7 * * *",
    start_date = pendulum.datetime(2026, 12, 29, tz="Asia/Seoul"),
    dagrun_timeout = timedelta(minutes=10),
    max_active_runs = 1,
    catchup = False,
    doc_md = __doc__,
    tags = [
        "priority:high", "platform:toss-api", "objective:sales", "credentials:api-key",
        "schedule:daily", "time:morning", "write:append", "plugin:dbt"
    ],
) as dag:

    PATH = "toss.api.settlement"

    @task(task_id="read_configs", retries=3, retry_delay=timedelta(minutes=1))
    def read_configs() -> dict:
        from airflow_utils import read_config
        return read_config(PATH, tables=True)

    @task(task_id="read_credentials", retries=3, retry_delay=timedelta(minutes=1))
    def read_credentials() -> list[dict]:
        from airflow_utils import read_config
        return read_config(PATH, credentials=True)["credentials"]


    @task(task_id="etl_toss_settlement", map_index_template="{{ credentials['merchant_id'] }}")
    def etl_toss_settlement(credentials: dict, configs: dict, **kwargs) -> dict:
        from airflow_utils import format_datetime
        return main(**credentials, date=format_datetime(kwargs, subdays=1), **configs)

    def main(
            access_key: str,
            secret_key: str,
            merchant_id: int | str,
            date: str,
            tables: dict[str, str],
            **kwargs,
        ) -> dict:
        from linkmerce.common.load import DuckDBConnection
        from linkmerce.api.toss.api import settlement
        from dual_load import load_table_from_duckdb
        source = "toss_settlement"

        with DuckDBConnection(tzinfo="Asia/Seoul") as conn:
            settlement(
                access_key = access_key,
                secret_key = secret_key,
                start_date = date,
                end_date = date,
                date_type = "PAYOUT_DATE",
                connection = conn,
                return_type = "none",
            )

            return {
                "context": {
                    "partitions": sorted(map(str, conn.unique(source, "DATE(payment_dt)"))),
                },
                "params": {
                    "merchant_id": merchant_id,
                    "date": date,
                    "date_type": "PAYOUT_DATE",
                },
                "result": load_table_from_duckdb(
                    connection = conn,
                    source_table = source,
                    target_table = tables["table"],
                ),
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


    etl_results = (etl_toss_settlement
        .partial(configs=read_configs())
        .expand(credentials=read_credentials()))

    dbt_date_range = generate_dbt_date_range(etl_results)
    dbt_run = dbt_bigquery_toss_order_group()

    dbt_date_range >> prepare_dbt_run() >> dbt_run >> finalize_dag_run()
