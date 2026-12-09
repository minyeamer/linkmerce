# 쿠키 수신기

확장 프로그램에서 쿠키 텍스트를 받아 호스트의 쿠키 파일을 갱신한다. Python 표준 라이브러리만 사용한다.

## 배포

1. `.env.example`을 `.env`로 복사한다. `COOKIE_RECEIVER_DIR`에 Airflow 워커가 사용하는 호스트 쿠키 디렉터리의 절대 경로를 지정한다. 사용할 하위 디렉터리를 미리 만들고 컨테이너 UID에 쓰기 권한을 부여한다. 파일은 `0640`으로 생성되므로 Airflow 워커가 같은 UID 또는 파일 그룹으로 읽을 수 있어야 한다.
2. `COOKIE_RECEIVER_TLS_DIR`에 `tls.crt`와 `tls.key`를 둔다. 노트북이 신뢰하는 인증서를 사용하고, 요청 주소가 인증서의 이름 또는 IP와 일치해야 한다. 컨테이너 UID 또는 GID에 인증서와 키 읽기 권한을 부여한다.
3. `COOKIE_RECEIVER_BIND_IP`에 서버의 LAN IPv4를, `COOKIE_RECEIVER_ALLOWED_CIDR`에 서버와 전송 노트북을 포함하는 사설 IPv4 서브넷을 지정한다. Linux의 호스트 네트워크 모드에서 서버는 이 인터페이스에만 바인딩하고 요청의 실제 출발지 IP를 검사한다. 기본 포트는 `35741`이다.
4. 사용할 대상별로 `*_IDS`에 계정 ID를 공백으로 구분해 넣는다. 여러 ID를 지정할 때는 값 전체를 따옴표로 감싼다. 쿠팡과 네이버에 각각 독립적인 토큰을 지정한다. 토큰은 영문자, 숫자, 밑줄, 하이픈으로 구성된 32자 이상의 무작위 문자열을 사용한다.
5. 이 디렉터리에서 `docker compose up -d --build`를 실행한다.

실제 로컬 경로, 토큰, 계정 ID는 Git에서 제외된 `.env`에 둔다.

## 확장 프로그램 요청

| POST 경로 | 쿠키 디렉터리 아래 저장 위치 | 토큰 |
| --- | --- | --- |
| `/api/cookies/coupang/wing/{vendor_id}` | `coupang/wing/{vendor_id}` | 쿠팡 |
| `/api/cookies/coupang/advertising/{vendor_id}` | `coupang/advertising/{vendor_id}` | 쿠팡 |
| `/api/cookies/naver/{userid}` | `naver/{userid}` | 네이버 |

`Authorization: Bearer <토큰>`과 `Content-Type: text/plain; charset=utf-8`을 보내고, 요청 본문에 `name=value; name2=value2` 형식의 문자열을 담는다. 본문은 최대 32 KiB다. 성공하면 파일을 원자적으로 교체한 뒤 `204 No Content`를 반환한다.

| 상태 | 의미 |
| --- | --- |
| `400` | 본문 길이 또는 쿠키 형식 오류 |
| `401` | 토큰 오류 |
| `403` | 허용 서브넷 밖의 요청 |
| `404` | 등록되지 않은 대상 |
| `408` | 본문 읽기 시간 초과 |
| `413` | 본문 크기 초과 |
| `415` | 지원하지 않는 본문 형식 |
| `500` | 파일 교체 실패 |
