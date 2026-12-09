"""
# 네이버 성과형 디스플레이 광고 로그인 파이프라인

## 동작 방식
1. Airflow 변수 `cookies`가 가리키는 경로 아래 `naver/{userid}`에서 로그인 쿠키를 읽는다.
2. 네이버 로그인 쿠키를 가지고 네이버 광고주센터의 디스플레이 광고 계정을 인증한다.
3. 쿠키에 'XSRF-TOKEN'이 추가되었다면 인증된 것으로 인식하고, 완성된 쿠키 문자열을 지정된 파일에 덮어쓴다.

## 인증 정보
- 네이버 계정 목록(searchad.users)과 디스플레이 광고 계정 목록(searchad.gfa)을 'customer_id'로 매칭한다.
- 디스플레이 광고 계정 정보에는 인증된 쿠키 문자열을 저장할 파일 경로(cookies)가 필요하다.

## 예외 상황
- 계정 보호조치, 비밀번호 변경 등의 사례로 네이버 로그인이 해제될 수 있다.
- 네이버 로그인이 해제되면 직접 수동 로그인 후 실패한 Task를 재실행한다.
"""

from airflow.sdk import DAG, task
from datetime import timedelta
import pendulum


with DAG(
    dag_id = "searchad_login_gfa",
    schedule = "0 5 * * *",
    start_date = pendulum.datetime(2026, 4, 9, tz="Asia/Seoul"),
    dagrun_timeout = timedelta(minutes=20),
    catchup = False,
    doc_md = __doc__,
    tags = [
        "priority:high", "platform:searchad", "objective:login",
        "schedule:daily", "time:morning", "write:file", "upstream:extension"
    ],
) as dag:

    @task(task_id="read_credentials", retries=3, retry_delay=timedelta(minutes=1))
    def read_credentials() -> list:
        """네이버 광고 계정 목록(`searchad.gfa`)과 사용자 목록(`searchad.users`)을 읽고,   
        `customer_id`로 매칭하여 로그인에 필요한 인증 정보를 구성한다.
        """
        from airflow_utils import read_credentials as read
        from linkmerce.utils.regex import regexp_extract

        gfa_accounts = read("searchad.gfa", skip_subpath=True)
        naver_users = read("searchad.users", skip_subpath=True)
        user_map = {user["customer_id"]: user for user in naver_users}

        credentials = list()
        for account in gfa_accounts:
            user = user_map.get(account["customer_id"])
            if not user:
                continue
            credentials.append({
                "account_no": account["account_no"],
                "customer_id": account["customer_id"],
                "userid": user["userid"],
                "passwd": user["passwd"],
                "save_to": regexp_extract(r"Path\(([^)]+)\)", account["cookies"]),
            })
        return credentials


    @task(task_id="login_gfa", map_index_template="{{ credentials['account_no'] }}")
    def login_gfa(credentials: dict) -> dict:
        from airflow.sdk import Variable
        from linkmerce.api.searchad.center import login as center_login
        from pathlib import Path

        cookie_path = Path(Variable.get("cookies")) / "naver" / str(credentials["userid"])
        naver_cookies = cookie_path.read_text(encoding="utf-8").strip()

        return {
            "account_no": credentials["account_no"],
            "userid": credentials["userid"],
            "cookies": center_login(credentials["account_no"], naver_cookies, credentials["save_to"]),
            "status": True,
        }


    login_gfa.expand(credentials=read_credentials())
