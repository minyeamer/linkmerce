"""
# 틱톡 광고 ETL 파이프라인

## 인증(Credentials)
틱톡 광고 API 인증 정보인 액세스 토큰과 광고 계정 ID가 필요하다.

## 추출(Extract)
계정별 캠페인, 광고그룹, 광고 목록을 수집하고,
추가로 실행 시점(data_interval_end)에서 1일 전을 기준으로 광고 성과 데이터를 가져온다.

## 변환(Transform)
JSON 형식의 응답 본문을 파싱하여 캠페인, 광고그룹, 소재,
그리고 광고 성과 데이터에 대한 각각의 DuckDB 테이블에 적재한다.

## 적재(Load)
- 각각의 캠페인, 광고그룹, 소재 테이블을 기존 BigQuery/Postgres 테이블과
  MERGE 문으로 병합해 최신 데이터를 덮어쓴다.
- 광고 성과 테이블은 대응되는 BigQuery/Postgres 테이블 끝에 추가한다.
- 적재 과정에서 수집한 광고 성과의 날짜 파티션 범위를 바탕으로 후속 dbt 모델을 실행한다.
"""

from airflow.sdk import DAG, task
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.models.taskinstance import TaskInstance
from cosmos import DbtTaskGroup
from datetime import timedelta
import pendulum


with DAG(
    dag_id = "tiktok_ads",
    schedule = "10 9 * * *",
    start_date = pendulum.datetime(2026, 12, 15, tz="Asia/Seoul"),
    dagrun_timeout = timedelta(minutes=10),
    catchup = False,
    doc_md = __doc__,
    tags = [
        "priority:high", "platform:tiktok-ads", "objective:ads", "credentials:api-key",
        "schedule:daily", "time:morning", "write:append", "write:merge", "plugin:dbt"
    ],
) as dag:

    PATH = "tiktok.api.ads"

    @task(task_id="read_configs", retries=3, retry_delay=timedelta(minutes=1))
    def read_configs() -> dict:
        from airflow_utils import read_config
        return read_config(PATH, tables=True, service_account=True)

    @task(task_id="read_credentials", retries=3, retry_delay=timedelta(minutes=1))
    def read_credentials() -> list:
        from airflow_utils import read_config
        return read_config(PATH, credentials=True)["credentials"]


    @task(task_id="etl_tiktok_campaign", map_index_template="{{ credentials['advertiser_id'] }}")
    def etl_tiktok_campaign(credentials: dict, configs: dict, **kwargs) -> dict:
        return main_object(ad_level="campaign", **credentials, **configs)

    @task(task_id="etl_tiktok_adgroup", map_index_template="{{ credentials['advertiser_id'] }}")
    def etl_tiktok_adgroup(credentials: dict, configs: dict, **kwargs) -> dict:
        return main_object(ad_level="adgroup", **credentials, **configs)

    @task(task_id="etl_tiktok_ad", map_index_template="{{ credentials['advertiser_id'] }}")
    def etl_tiktok_ad(credentials: dict, configs: dict, **kwargs) -> dict:
        return main_object(ad_level="ad", **credentials, **configs)

    def main_object(
            ad_level: str,
            access_token: str,
            advertiser_id: int | str,
            tables: dict[str, str],
            merge: dict[str, dict],
            **kwargs
        ) -> dict:
        from linkmerce.common.load import DuckDBConnection
        from dual_load import merge_table_from_duckdb
        from importlib import import_module
        extract = getattr(import_module("linkmerce.api.tiktok.api"), ad_level)
        source = f"tiktok_{ad_level}"

        with DuckDBConnection(tzinfo="Asia/Seoul") as conn:
            extract(
                access_token = access_token,
                advertiser_id = advertiser_id,
                primary_status = "STATUS_ALL",
                connection = conn,
                progress = False,
                return_type = "none",
            )

            return {
                "params": {
                    "ad_level": ad_level,
                    "advertiser_id": advertiser_id,
                    "primary_status": "STATUS_ALL",
                },
                "result": merge_table_from_duckdb(
                    connection = conn,
                    source_table = source,
                    target_table = tables[ad_level],
                    **merge[ad_level],
                )
            }


    @task(task_id="etl_tiktok_report", map_index_template="{{ credentials['advertiser_id'] }}")
    def etl_tiktok_report(credentials: dict, configs: dict, **kwargs) -> dict:
        from airflow_utils import format_datetime
        return main_report(**credentials, date=format_datetime(kwargs, subdays=1), **configs)

    def main_report(
            access_token: str,
            advertiser_id: int | str,
            date: str,
            tables: dict[str, str],
            **kwargs
        ) -> dict:
        from linkmerce.common.load import DuckDBConnection
        from linkmerce.api.tiktok.api import sync_report
        from dual_load import load_table_from_duckdb
        source = "tiktok_sync_report"

        with DuckDBConnection(tzinfo="Asia/Seoul") as conn:
            sync_report(
                access_token = access_token,
                advertiser_id = advertiser_id,
                start_date = date,
                end_date = date,
                connection = conn,
                progress = False,
                return_type = "none",
            )

            return {
                "context": {
                    "partitions": sorted(map(str, conn.unique(source, "ymd"))),
                },
                "params": {
                    "date": date,
                },
                "result": load_table_from_duckdb(
                    connection = conn,
                    source_table = source,
                    target_table = tables["report"],
                )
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


    def dbt_bigquery_tiktok_ads_group() -> DbtTaskGroup:
        from dbt_cosmos import dynamic_mapping_dbt_bigquery
        return dynamic_mapping_dbt_bigquery(
            group_id = "dbt_bigquery_tiktok_ads",
            selector = "tiktok_ads",
            ds_task_id = "generate_dbt_date_range",
        )

    def dbt_postgres_tiktok_ads_group() -> DbtTaskGroup:
        from dbt_cosmos import dynamic_mapping_dbt_postgres
        return dynamic_mapping_dbt_postgres(
            group_id = "dbt_postgres_tiktok_ads",
            selector = "tiktok_ads",
            ds_task_id = "generate_dbt_date_range",
        )


    @task(task_id="finalize_dag_run", trigger_rule="all_done")
    def finalize_dag_run(ti: RuntimeTaskInstance):
        from dbt_cosmos import raise_on_failure
        raise_on_failure(ti)


    configs = read_configs()
    credentials = read_credentials()

    etl_campaign_results = (etl_tiktok_campaign
    .partial(configs=configs)
    .expand(credentials=credentials))

    etl_adgroup_results = (etl_tiktok_adgroup
    .partial(configs=configs)
    .expand(credentials=credentials))

    etl_ad_results = (etl_tiktok_ad
    .partial(configs=configs)
    .expand(credentials=credentials))

    etl_report_results = (etl_tiktok_report
    .partial(configs=configs)
    .expand(credentials=credentials))

    etl_object_results = [etl_campaign_results, etl_adgroup_results, etl_ad_results]
    etl_object_results >> etl_report_results

    dbt_date_range = generate_dbt_date_range(etl_report_results)
    dbt_run = [dbt_bigquery_tiktok_ads_group(), dbt_postgres_tiktok_ads_group()]

    dbt_date_range >> prepare_dbt_run() >> dbt_run >> finalize_dag_run()
