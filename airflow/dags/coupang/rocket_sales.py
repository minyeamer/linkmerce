"""
# 쿠팡 로켓그로스 정산 리포트 ETL 파이프라인

> 안내) 'coupang_rocket_order' Dag이 실행 중이라면 완료될 때까지 대기한다.

## 인증(Credentials)
Airflow 변수 `cookies`가 가리키는 경로 아래 `coupang/wing/{vendor_id}`에서 로그인 쿠키를 읽는다.

## 추출(Extract)
실행 시점(data_interval_end) 전일이 포함된 1주간 매출인식일 기준으로 집계된
판매 수수료 리포트와 입출고비/배송비 리포트를 다운로드한다.
(월요일부터 일요일까지를 한 주로 본다.)

## 변환(Transform)
- 엑셀 바이너리 형식의 정산 리포트를 JSON 형식으로 변환하고 리포트 유형별 DuckDB 테이블에 적재한다.
- 변환된 데이터를 BigQuery/Postgres 테이블에 적재한 후 테이블 함수를 실행하여 통합된 정산 리포트를 생성한다.
  매출인식일의 종료일 기준으로 최근 60일 간 주문 데이터를 조회해 통합된 정산 리포트에 결제일시를 연결한다.

## 적재(Load)
- 각각의 정산 리포트를 대응되는 BigQuery/Postgres 테이블과 MERGE 문으로 병합한다.
- 통합된 정산 리포트의 결제일시 파티션 범위를 바탕으로 후속 dbt 모델을 실행한다.
"""

from airflow.sdk import DAG, task
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.models.taskinstance import TaskInstance
from cosmos import DbtTaskGroup
from datetime import timedelta
from textwrap import dedent
import pendulum


with DAG(
    dag_id = "coupang_rocket_sales",
    schedule = "1 9 * * *",
    start_date = pendulum.datetime(2026, 11, 24, tz="Asia/Seoul"),
    dagrun_timeout = timedelta(minutes=10),
    catchup = False,
    doc_md = __doc__,
    tags = [
        "priority:high", "platform:coupang-wing", "objective:sales", "credentials:cookies",
        "schedule:daily", "time:morning", "write:merge", "plugin:dbt", "upstream:extension"
    ],
) as dag:

    PATH = "coupang.wing.rocket_sales"

    @task(task_id="read_configs", retries=3, retry_delay=timedelta(minutes=1))
    def read_configs() -> dict:
        from airflow_utils import read_config
        return read_config(PATH, tables=True)

    @task(task_id="read_credentials", retries=3, retry_delay=timedelta(minutes=1))
    def read_credentials() -> list:
        from airflow_utils import read_cookies
        return read_cookies(
            cookie_path = "coupang/wing",
            map_index = "vendor_id",
            key_path = PATH,
            is_valid = (lambda vendor: vendor.get("wing", True)),
        )


    @task(task_id="etl_coupang_rocket_sales", map_index_template="{{ credentials['vendor_id'] }}")
    def etl_coupang_rocket_sales(credentials: dict, configs: dict, **kwargs) -> dict:
        from airflow_utils import get_datetime
        dates = dict(zip(["start_date", "end_date"], generate_sales_date(get_datetime(kwargs))))
        return main(**credentials, **dates, **configs)

    def generate_sales_date(data_interval_end: pendulum.DateTime) -> tuple[str, str]:
        """실행 시점(data_interval_end)의 전일이 포함된 월요일-일요일 주간을 계산해 조회 기간을 반환한다.
        쿠팡 정산 리포트의 월초 절단을 고려해 주간 범위에 월 1일이 포함되면 전일이 속한 보고서 기간을 조회한다.
        """
        def get_last_monday(datetime: pendulum.DateTime) -> pendulum.DateTime:
            weekday = datetime.day_of_week # Monday: 0 - Sunday: 6
            return datetime if weekday == 0 else datetime.subtract(days=weekday)

        yesterday = data_interval_end.subtract(days=1)
        start_date = get_last_monday(yesterday)
        end_date = start_date.add(days=6)
        first_of_month = end_date.start_of("month")

        if start_date <= first_of_month <= end_date:
            if yesterday < first_of_month:
                start_date = start_date.subtract(days=1)
                end_date = first_of_month
            else:
                start_date = first_of_month
        return start_date.format("YYYY-MM-DD"), end_date.format("YYYY-MM-DD")

    def main(
            cookies: str,
            vendor_id: str,
            start_date: str,
            end_date: str,
            tables: dict[str, str],
            merge: dict[str, dict],
            **kwargs
        ) -> dict:
        from linkmerce.common.load import DuckDBConnection
        from linkmerce.api.coupang.wing import rocket_settlement_download
        from dual_load import merge_table_from_duckdb
        sources = {"sales": "coupang_rocket_sales", "shipping": "coupang_rocket_shipping"}

        with DuckDBConnection(tzinfo="Asia/Seoul") as conn:
            rocket_settlement_download(
                cookies = cookies,
                vendor_id = vendor_id,
                start_date = start_date,
                end_date = end_date,
                date_type = "SALES",
                progress = False,
                connection = conn,
                return_type = "none",
            )

            sales_dates = conn.unique(sources["sales"], "sales_date")
            shipping_dates = conn.unique(sources["shipping"], "sales_date")

            return {
                "context": {
                    "partitions": sorted(map(str, set(sales_dates + shipping_dates))),
                },
                "params": {
                    "vendor_id": vendor_id,
                    "start_date": start_date,
                    "end_date": end_date,
                    "date_type": "SALES",
                },
                "results": {
                    "sales": merge_table_from_duckdb(
                        connection = conn,
                        source_table = sources["sales"],
                        target_table = tables["sales"],
                        **merge["sales"],
                        where_clause = conn.expr_date_range("T.sales_date", sales_dates),
                        execute = bool(sales_dates),
                    ),
                    "shipping": merge_table_from_duckdb(
                        connection = conn,
                        source_table = sources["shipping"],
                        target_table = tables["shipping"],
                        **merge["shipping"],
                        where_clause = conn.expr_date_range("T.sales_date", shipping_dates),
                        execute = bool(shipping_dates),
                    ),
                }
            }


    def wait_for_coupang_rocket_order() -> bool:
        from airflow_api import authenticate, list_dagruns

        running_dag_runs = list_dagruns(
            access_token = authenticate(),
            dag_ids = ["coupang_rocket_order"],
            states = ["queued", "running"],
            page_limit = 100,
        )
        return not running_dag_runs

    wait_for_coupang_rocket_order_sensor = PythonSensor(
        task_id = "wait_for_coupang_rocket_order",
        python_callable = wait_for_coupang_rocket_order,
        mode = "reschedule",
        poke_interval = 10,
        timeout = int(timedelta(minutes=8).total_seconds()),
        trigger_rule = "all_done",
    )


    @task(task_id="rebuild_coupang_rocket_settlement")
    def rebuild_coupang_rocket_settlement(configs: dict, results: list[dict]) -> dict:
        """PostgreSQL 테이블 함수를 사용해 결제일이 포함된 쿠팡 정산 리포트를 생성하고,
        DuckDB를 경유해 BigQuery/Postgres 테이블에 MERGE 문으로 반영한다.
        """
        # 1. `etl_coupang_rocket_sales` Task 결과로부터 매출인식일의 시작일과 종료일을 계산
        from dbt_cosmos import generate_dbt_date_range as generate
        date_range = generate(results, "context.partitions")
        if not date_range:
            return {"context": {"partitions": list()}, "params": dict(), "result": dict()}

        params = {
            "sales_start_date": date_range["ds_start_date"],
            "sales_end_date": date_range["ds_end_date"],
            "order_start_date": str(pendulum.parse(date_range["ds_end_date"]).subtract(days=60)),
            "order_end_date": date_range["ds_end_date"],
        }
        keys = [f"{a}_{b}_date" for a in ["sales", "order"] for b in ["start", "end"]]

        # 2. PostgreSQL 테이블 함수를 사용해 결제일이 포함된 쿠팡 정산 리포트 조회
        from airflow.sdk import Connection
        from linkmerce.extensions.postgres import PostgresClient
        postgres = Connection.get("postgres")
        dsn = (f"postgresql://{postgres.login}:{postgres.password}"
                f"@{postgres.host}:{postgres.port}/{postgres.schema}")

        with PostgresClient(dsn) as client:
            rows = client.fetch_all_to_parquet(
                query = build_settlement_query(configs["functions"]["settlement"]),
                params = tuple(params[key] for key in keys),
            )

        # 3. DuckDB를 경유해 BigQuery/Postgres 테이블에 MERGE 문으로 반영
        from linkmerce.common.load import DuckDBConnection
        from dual_load import execute_table, merge_table_from_duckdb
        source = "coupang_rocket_settlement"
        target = configs["tables"]["settlement"]

        with DuckDBConnection(tzinfo="Asia/Seoul") as conn:
            conn.create_table_from_parquet(source, rows)
            if not conn.table_has_rows(source):
                return {"context": {"partitions": list()}, "params": params, "result": dict()}

            # 3-1. 덮어쓸 데이터 중에 기존 BigQuery/Postgres 테이블과 날짜 파티션이 다른 경우가 있다면 제거
            mismatched_rows = conn.fetch_all_to_json(
                f"SELECT * FROM {source} WHERE mismatched_partitions IS NOT NULL"
                " AND len(mismatched_partitions) > 0")
            if mismatched_rows:
                kwargs = {"pg_kwargs": {"commit": True, "close": True}, "bq_kwargs": {"wait": True}}
                execute_table(delete_settlement_query(target, mismatched_rows), **kwargs)
            conn.execute(f"ALTER TABLE {source} DROP mismatched_partitions")

            partitions = conn.unique(source, "DATE(payment_dt)")

            return {
                "context": {
                    "partitions": sorted(map(str, partitions)),
                },
                "params": params,
                "result": merge_table_from_duckdb(
                    connection = conn,
                    source_table = source,
                    target_table = target,
                    **configs["merge"]["settlement"],
                    where_clause = conn.expr_datetime_range("T.payment_dt", partitions),
                ),
            }

    def build_settlement_query(table_function: str) -> str:
        return dedent(f"""
            SELECT
                vendor_id
                , order_id
                , product_id
                , option_id
                , settlement_type
                , order_quantity
                , payment_amount
                , settlement_amount
                , delivery_fee
                , payment_dt
                , sales_date
                , has_matched_order
                , mismatched_partitions
            FROM {table_function}(%s::date, %s::date, %s::date, %s::date)
            """).strip()

    def delete_settlement_query(target_table: str, rows: list[dict]) -> str:
        conditions, partitions = list(), set()
        keys = ["vendor_id", "order_id", "option_id", "settlement_type"]
        expr = lambda x: x if isinstance(x, int) else f"'{x}'"

        for row in rows:
            for partition in row["mismatched_partitions"]:
                conditions.append('('+" AND ".join(
                    [f"payment_dt = '{partition}'"] +
                    [f"{column} = {expr(row[column])}" for column in keys])+')')
                partitions.add(partition)

        return (f"DELETE FROM {target_table} WHERE "
            f"(payment_dt >= '{min(partitions)}' AND payment_dt <= '{max(partitions)}')"
            " AND ({})".format(" OR ".join(conditions)))


    @task(task_id="generate_dbt_date_range")
    def generate_dbt_date_range(result: dict) -> dict:
        from dbt_cosmos import generate_dbt_date_range as generate
        return generate(result, "context.partitions")


    @task.short_circuit(task_id="prepare_dbt_run", ignore_downstream_trigger_rules=False)
    def prepare_dbt_run(ti: TaskInstance, **kwargs) -> bool:
        date_range = ti.xcom_pull(task_ids="generate_dbt_date_range")
        if isinstance(date_range, dict):
            return bool(date_range.get("ds_start_date") and date_range.get("ds_end_date"))
        return False


    def dbt_bigquery_coupang_rocket_order_group() -> DbtTaskGroup:
        from dbt_cosmos import dynamic_mapping_dbt_bigquery
        return dynamic_mapping_dbt_bigquery(
            group_id = "dbt_bigquery_coupang_rocket_order",
            selector = "coupang_rocket_order",
            ds_task_id = "generate_dbt_date_range",
        )

    def dbt_postgres_coupang_rocket_order_group() -> DbtTaskGroup:
        from dbt_cosmos import dynamic_mapping_dbt_postgres
        return dynamic_mapping_dbt_postgres(
            group_id = "dbt_postgres_coupang_rocket_order",
            selector = "coupang_rocket_order",
            ds_task_id = "generate_dbt_date_range",
        )


    @task(task_id="finalize_dag_run", trigger_rule="all_done")
    def finalize_dag_run(ti: TaskInstance):
        from dbt_cosmos import raise_on_failure
        raise_on_failure(ti)


    configs = read_configs()
    etl_results = (etl_coupang_rocket_sales
        .partial(configs=configs)
        .expand(credentials=read_credentials()))

    rebuild_result = rebuild_coupang_rocket_settlement(configs, etl_results)
    etl_results >> wait_for_coupang_rocket_order_sensor >> rebuild_result

    dbt_date_range = generate_dbt_date_range(rebuild_result)
    dbt_run = [dbt_bigquery_coupang_rocket_order_group(), dbt_postgres_coupang_rocket_order_group()]

    rebuild_result >> dbt_date_range >> prepare_dbt_run() >> dbt_run >> finalize_dag_run()
