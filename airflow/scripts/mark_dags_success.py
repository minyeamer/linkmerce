from __future__ import annotations

import argparse
from croniter import croniter
import datetime as dt
import os
import pendulum
import requests
import sys
import time


AIRFLOW_WWW_BASE_URL = os.environ.get("AIRFLOW_WWW_BASE_URL", "http://localhost")
AIRFLOW_WWW_PORT = os.environ.get("AIRFLOW_WWW_PORT", "8080")
AIRFLOW_URL = f"{AIRFLOW_WWW_BASE_URL}:{AIRFLOW_WWW_PORT}"

AIRFLOW_USERNAME = os.environ.get("AIRFLOW_WWW_USER_USERNAME", "airflow")
AIRFLOW_PASSWORD = os.environ.get("AIRFLOW_WWW_USER_PASSWORD", "airflow")

# ANSI 이스케이프 시퀀스 - 색상 코드
RED = "\033[91m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
BLUE = "\033[94m"
RESET = "\033[0m"

KST = pendulum.timezone("Asia/Seoul")
NOW = pendulum.now(KST)
print(f"NOW(KST): {NOW.strftime('%Y-%m-%d %H:%M:%S %Z')}")


def last_cron_utc(cron_expr: str) -> str:
    """KST 기반 cron 표현식의 가장 최근 과거 실행 시점을 UTC ISO 문자열로 반환한다."""
    cron = croniter(cron_expr, dt.datetime(*NOW.timetuple()[:6]))
    prev = cron.get_prev(dt.datetime)
    prev_kst = pendulum.datetime(*prev.timetuple()[:6], tz=KST)
    return prev_kst.in_timezone("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")


def last_multi_cron_utc(cron_exprs: list[str]) -> str:
    """MultipleCronTriggerTimetable: 여러 cron 표현식 중 가장 최근 과거 실행 시점을 반환한다."""
    return max(last_cron_utc(expr) for expr in cron_exprs)


# `schedule=None`인 DAG은 제외
SCHEDULED_DAGS = {
    # 매일 1회 ───────────────────────────────────────────────────────────────
    "postgres_partman_maintenance": last_cron_utc("0 0 * * *"), # 00:00 KST
    # "naver_brand_price": last_cron_utc("1 0 * * *"), # 00:01 KST
    "coupang_order_claim": last_cron_utc("30 0 * * *"), # 00:30 KST
    # "naver_hcenter_login": last_cron_utc("0 1 * * *"), # 01:00 KST
    "cj_loisparcel_invoice": last_cron_utc("0 2 * * *"), # 02:00 KST
    # "naver_product_stock": last_cron_utc("0 3 * * *"), # 03:00 KST
    "searchad_login_gfa": last_cron_utc("0 5 * * *"), # 05:00 KST
    "searchad_report_gfa": last_cron_utc("20 5 * * *"), # 05:20 KST
    "searchad_report_sad": last_cron_utc("40 5 * * *"), # 05:40 KST
    "dable_ads": last_cron_utc("30 7 * * *"), # 07:30 KST
    "google_ads": last_cron_utc("50 7 * * *"), # 07:50 KST
    "meta_ads": last_cron_utc("40 7 * * *"), # 07:40 KST
    "toss_settlement": last_cron_utc("50 7 * * *"), # 07:50 KST
    "naver_connect_sales": last_cron_utc("10 8 * * *"), # 08:10 KST
    # "smartstore_bizdata": last_cron_utc("10 8 * * *"), # 08:10 KST
    "ebay_auction_ads": last_cron_utc("20 8 * * *"), # 08:20 KST
    "coupang_settlement": last_cron_utc("30 8 * * *"), # 08:30 KST
    "ebay_gmarket_ads": last_cron_utc("40 8 * * *"), # 08:40 KST
    "coupang_rocket_sales": last_cron_utc("1 9 * * *"), # 09:01 KST
    "coupang_ads": last_cron_utc("5 9 * * *"), # 09:05 KST
    "tiktok_ads": last_cron_utc("10 9 * * *"), # 09:10 KST
    "ebay_item": last_cron_utc("10 23 * * *"), # 23:10 KST
    "sabangnet_order": last_cron_utc("30 23 * * *"), # 23:30 KST
    # 매일 n회 ───────────────────────────────────────────────────────────────
    "ebay_order": last_multi_cron_utc("0 */1 * * *"), # 매일 1시간 간격
    # "naver_shop_rank": last_cron_utc("0 6-18 * * *"), # 06~18시 정각
    # "naver_cafe_search": last_cron_utc("0,10,20,30,40,50 8,9 * * *"), # 08~09시 10분 간격
    # "naver_main_search": last_cron_utc("0,10,20,30,40,50 8,9 * * *"), # 08~09시 10분 간격
    # 평일(월-금)만 ───────────────────────────────────────────────────────────
    "searchad_contract": last_cron_utc("30 5 * * 1-5"), # 05:30 KST
    "searchad_master_gfa": last_cron_utc("30 5 * * 1-5"), # 05:30 KST
    "sabangnet_account": last_cron_utc("20 22 * * 1-5"), # 22:20 KST
    "toss_product": last_cron_utc("40 22 * * 1-5"), # 22:40 KST
    "cafe24_product": last_cron_utc("50 22 * * 1-5"), # 22:50 KST
    "coupang_product": last_cron_utc("0 23 * * 1-5"), # 23:00 KST
    "sabangnet_product": last_cron_utc("20 23 * * 1-5"), # 23:20 KST
    "smartstore_product": last_cron_utc("30 23 * * 1-5"), # 23:30 KST
    "searchad_master_sad": last_cron_utc("40 23 * * 1-5"), # 23:40 KST
    # MultipleCronTriggerTimetable ──────────────────────────────────────────
    "cafe24_order": last_multi_cron_utc(["*/10 9-19 * * 1-5", "0 0-8,20-23 * * 1-5", "0 * * * 0,6"]),
    "coupang_order": last_multi_cron_utc(["*/10 9-19 * * 1-5", "0 0-8,20-23 * * 1-5", "0 * * * 0,6"]),
    "coupang_rocket_order": last_multi_cron_utc(["*/10 9-19 * * 1-5", "0 0-8,20-23 * * 1-5", "0 * * * 0,6"]),
    "smartstore_order": last_multi_cron_utc(["*/10 9-19 * * 1-5", "0 0-8,20-23 * * 1-5", "0 * * * 0,6"]),
    # ㄴ 영업시간 10분 간격 / 그 외 1시간 간격
    "sabangnet_invoice": last_multi_cron_utc(["30 10 * * 1-5", "30 14 * * 1-5", "50 23 * * 1-5"]),
    # ㄴ 평일 10:30 / 14:30 / 23:50
    "ecount_product": last_cron_utc(["50 10 * * 1-5", "20 17 * * 1-5"]),
    # ㄴ 평일 10:50 / 17:20
    "cj_eflexs_stock": last_cron_utc(["0 11,20 * * *", "30 17 * * *"]),
    "coupang_rocket_inventory": last_cron_utc(["0 11,20 * * *", "30 17 * * *"]),
    "ecount_inventory": last_cron_utc(["0 11,20 * * *", "30 17 * * *"]),
    # ㄴ 매일 11:00 / 17:30 / 20:00
    "stock_report": last_cron_utc(["0 11 * * 1-5", "30 17 * * 1-5"]),
    # ㄴ 매일 11:00 / 17:30
}


def build_auth_headers() -> dict[str, str]:
    """Airflow REST API 사용을 위한 액세스 토큰을 발급받고, 토큰을 HTTP 요청 헤더에 포함해 반환한다."""
    import os
    import requests
    url = f"{AIRFLOW_URL}/auth/token"
    body = {"username": AIRFLOW_USERNAME, "password": AIRFLOW_PASSWORD}
    headers = {"Content-Type": "application/json"}
    with requests.post(url, json=body, headers=headers, timeout=30) as response:
        response.raise_for_status()
        access_token = response.json()["access_token"]
        return {"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"}


def mark_dag_success(dag_id: str, logical_date: str, headers: dict[str, str]):
    """최근 과거 실행 시점을 기준으로 DAG을 실행 요청하고, 즉시 `success` 상태로 변경한다."""
    print(f"--- Processing {BLUE}{dag_id}{RESET} @ {BLUE}{logical_date}{RESET} ---")

    # 1. Trigger DagRun
    trigger_url = f"{AIRFLOW_URL}/api/v2/dags/{dag_id}/dagRuns"
    trigger_body = {
        "logical_date": logical_date,
        "note": "Initial setup: marked as success to prevent immediate execution"
    }
    trigger_response = requests.post(trigger_url, json=trigger_body, headers=headers)

    if trigger_response.status_code in [200, 201]:
        run_id = trigger_response.json()["dag_run_id"]
        print(f"{GREEN}Successfully triggered:{RESET} {run_id}")
    elif trigger_response.status_code == 409:
        print(f"{YELLOW}SKIP: DAG run already exists.{RESET}")
        return
    else:
        print(f"{RED}Failed to trigger: {trigger_response.status_code} - {trigger_response.text}{RESET}")
        return

    # 2. Mark as Success
    patch_url = f"{AIRFLOW_URL}/api/v2/dags/{dag_id}/dagRuns/{run_id}"
    patch_body = {"state": "success"}
    patch_response = requests.patch(patch_url, json=patch_body, headers=headers)

    if patch_response.status_code == 200:
        print(f"{GREEN}DONE: '{run_id}' marked as SUCCESS.{RESET}")
    else:
        print(f"{RED}Error marking success: {patch_response.status_code} - {patch_response.text}{RESET}")
    return


def parse_args() -> argparse.Namespace:
    """부분 실행할 `dag-ids`를 인자로 입력받는다."""
    parser = argparse.ArgumentParser(
        description="Trigger scheduled DAG runs and immediately mark them as success."
    )
    parser.add_argument(
        "--dag-ids",
        help="Comma-separated Dag IDs to process. Defaults to all scheduled DAGs.",
        default = str(),
        type = str,
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    dag_ids = set(args.dag_ids.split(',') if args.dag_ids else SCHEDULED_DAGS.keys())

    count, headers = 0, build_auth_headers()
    for dag_id, last_date in SCHEDULED_DAGS.items():
        if (not dag_ids) or (dag_id in dag_ids):
            mark_dag_success(dag_id, last_date, headers)
            count += 1
            time.sleep(0.5)
    print(f"\n{GREEN}--- {count} scheduled DAGs have been processed ---{RESET}")
