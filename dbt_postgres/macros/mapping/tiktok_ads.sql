{% macro tiktok_ads__campaign_type_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'MANUAL', '수동 캠페인')
  , (1, 'SMART_PLUS', 'Smart+ 캠페인')
  , (2, 'UPGRADED_SMART_PLUS', '업그레이드된 Smart+ 캠페인')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro tiktok_ads__objective_type_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'APP_PROMOTION', '앱 프로모션')
  , (1, 'WEB_CONVERSIONS', '웹사이트 전환')
  , (2, 'APP_INSTALL', '앱 설치')
  , (3, 'CONVERSIONS', '전환')
  , (4, 'REACH', '도달')
  , (5, 'BRAND_CONSIDERATION', '브랜드 고려도 향상')
  , (6, 'TRAFFIC', '방문 유도')
  , (7, 'VIDEO_VIEWS', '동영상 재생')
  , (8, 'CATALOG_SALES', '카탈로그 프로모션')
  , (9, 'PRODUCT_SALES', '상품 판매')
  , (10, 'ENGAGEMENT', '상호작용')
  , (11, 'LEAD_GENERATION', '잠재 고객 수집')
  , (12, 'SHOP_PURCHASES', '상품 홍보')
  , (13, 'RF_APP_INSTALL', '앱 설치 (R&F)')
  , (14, 'RF_ENGAGEMENT', '상호작용 (R&F)')
  , (15, 'RF_REACH', '도달 (R&F)')
  , (16, 'TOPVIEW_REACH', '예약형 TopView')
  , (17, 'RF_TRAFFIC', '방문 유도 (R&F)')
  , (18, 'RF_VIDEO_VIEW', '동영상 재생 (R&F)')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro tiktok_ads__shopping_ads_type_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'VIDEO', '동영상 쇼핑 광고')
  , (1, 'LIVE', '라이브 쇼핑 광고')
  , (2, 'PRODUCT_SHOPPING_ADS', '상품 쇼핑 광고')
  , (3, 'CATALOG_LISTING_ADS', '카탈로그 상품 목록 광고')
  , (4, 'UNSET', '설정되지 않음')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro tiktok_ads__product_source_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'UNSET', '설정되지 않음')
  , (1, 'CATALOG', '상품 카탈로그')
  , (2, 'STORE', 'TikTok Shop')
  , (3, 'SHOWCASE', 'TikTok 쇼케이스')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro tiktok_ads__promotion_type_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'APP_ANDROID', '안드로이드 앱')
  , (1, 'APP_IOS', 'iOS 앱')
  , (2, 'MINI_APP', 'Minis 시리즈')
  , (3, 'MINI_GAME', 'Minis 미니게임')
  , (4, 'GAME', '게임')
  , (5, 'WEBSITE', '랜딩 페이지')
  , (6, 'LEAD_GENERATION', '인스턴트 양식')
  , (7, 'LEAD_GEN_CLICK_TO_TT_DIRECT_MESSAGE', '다이렉트 메시지')
  , (8, 'LEAD_GEN_CLICK_TO_SOCIAL_MEDIA_APP_MESSAGE', '메시징 앱')
  , (9, 'LEAD_GEN_CLICK_TO_CALL', '전화 통화')
  , (10, 'WEBSITE_OR_DISPLAY', '노출 페이지')
  , (11, 'TIKTOK_SHOP', 'TikTok Shop')
  , (12, 'VIDEO_SHOPPING', '동영상 쇼핑')
  , (13, 'LIVE_SHOPPING', '라이브 쇼핑')
  , (14, 'PSA_PRODUCT', '상품 쇼핑 광고')
  , (15, 'myTracker', 'myTracker')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro tiktok_ads__optimization_event_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'ACTIVE', '앱 설치')
  , (1, 'ACTIVE_PAY', '앱 결제 완료')
  , (2, 'ACTIVE_REGISTER', '앱 회원가입')
  , (3, 'ADD_TO_WISHLIST', '위시리스트 추가')
  , (4, 'COMPLETE_TUTORIAL', '튜토리얼 완료')
  , (5, 'CREATE_GAMEROLE', '게임 캐릭터 생성')
  , (6, 'CREATE_GROUP', '게임 팀 생성')
  , (7, 'IN_APP_AD_CLICK', '앱 내 광고 클릭')
  , (8, 'IN_APP_AD_IMPR', '앱 내 광고 노출')
  , (9, 'IN_APP_CART', '앱 내 장바구니 추가')
  , (10, 'IN_APP_DETAIL_UV', '콘텐츠 조회')
  , (11, 'JOIN_GROUP', '게임 팀 가입')
  , (12, 'LAUNCH_APP', '앱 실행')
  , (13, 'LIVE_CLICK_PRODUCT_ACTION', '라이브 상품 링크 클릭')
  , (14, 'SUBSCRIBE', '구독')
  , (15, 'UPDATE_LEVEL', '레벨 달성')
  , (16, 'DAY7_RETENTION', '7일 잔존')
  , (17, 'PREFERRED_LEAD', '선호 잠재 고객')
  , (18, 'ADD_BILLING', '결제 정보 추가')
  , (19, 'BUTTON', '버튼 클릭')
  , (20, 'CONSULT', '상담 요청')
  , (21, 'DOWNLOAD_START', '다운로드')
  , (22, 'FORM', '잠재 고객 양식 제출')
  , (23, 'INITIATE_ORDER', '결제 절차 시작')
  , (24, 'ON_WEB_ADD_TO_WISHLIST', '웹 위시리스트 추가')
  , (25, 'ON_WEB_CART', '웹 장바구니 추가')
  , (26, 'ON_WEB_DETAIL', '웹 콘텐츠 조회')
  , (27, 'ON_WEB_ORDER', '웹 주문 완료')
  , (28, 'ON_WEB_REGISTER', '웹 회원가입 완료')
  , (29, 'ON_WEB_SEARCH', '웹 검색')
  , (30, 'ON_WEB_SUBSCRIBE', '웹 구독')
  , (31, 'SHOPPING', '구매 완료')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro tiktok_ads__optimization_goal_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'CLICK', '클릭 수')
  , (1, 'CONVERT', '전환')
  , (2, 'INSTALL', '앱 설치')
  , (3, 'IN_APP_EVENT', '앱 내 이벤트 최적화')
  , (4, 'SHOW', '노출 수')
  , (5, 'VIDEO_VIEW', '동영상 재생')
  , (6, 'REACH', '도달 수')
  , (7, 'LEAD_GENERATION', '잠재 고객 생성')
  , (8, 'LEADS', '잠재 고객 확보')
  , (9, 'WEBSITE_ENGAGEMENT', '웹사이트 상호작용')
  , (10, 'CONVERSATION', '메시지 대화')
  , (11, 'FOLLOWERS', '계정 팔로워 확보')
  , (12, 'PROFILE_VIEWS', '프로필 방문')
  , (13, 'PAGE_VISIT', '페이지 방문')
  , (14, 'VALUE', '가치 또는 총매출')
  , (15, 'AUTOMATIC_VALUE_OPTIMIZATION', '자동 가치 최적화')
  , (16, 'GMV', '총상품거래액(GMV) 필터')
  , (17, 'PURCHASES', '구매 최적화 필터')
  , (18, 'INITIATE_CHECKOUTS', '결제 시작 최적화 필터')
  , (19, 'MT_LIVE_ROOM', '라이브 시청자 체류 시간')
  , (20, 'PRODUCT_CLICK_IN_LIVE', '라이브 중 상품 링크 클릭 수')
  , (21, 'ENGAGED_VIEW', '6초 시청')
  , (22, 'ENGAGED_VIEW_FIFTEEN', '15초 시청')
  , (23, 'TRAFFIC_LANDING_PAGE_VIEW', '랜딩 페이지 조회')
  , (24, 'CONVERSION_LEADS', '잠재 고객 전환')
  , (25, 'DESTINATION_VISIT', '목표 페이지 방문')
  , (26, 'PREFERRED_LEAD', '선호 조건에 맞는 잠재 고객')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro tiktok_ads__ad_type_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'Search', '검색 광고')
  , (1, 'In-Feed', '인피드 광고')
  , (2, 'TikTok Ad Network', '틱톡 광고 네트워크')
) AS mapping(seq, code, label)
{%- endmacro %}
