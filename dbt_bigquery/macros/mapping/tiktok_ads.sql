{% macro tiktok_ads__campaign_type_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'MANUAL' AS code, '수동 캠페인' AS label)
  , STRUCT(1 AS seq, 'SMART_PLUS' AS code, 'Smart+ 캠페인' AS label)
  , STRUCT(2 AS seq, 'UPGRADED_SMART_PLUS' AS code, '업그레이드된 Smart+ 캠페인' AS label)
])
{%- endmacro %}

{% macro tiktok_ads__objective_type_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'APP_PROMOTION' AS code, '앱 프로모션' AS label)
  , STRUCT(1 AS seq, 'WEB_CONVERSIONS' AS code, '웹사이트 전환' AS label)
  , STRUCT(2 AS seq, 'APP_INSTALL' AS code, '앱 설치' AS label)
  , STRUCT(3 AS seq, 'CONVERSIONS' AS code, '전환' AS label)
  , STRUCT(4 AS seq, 'REACH' AS code, '도달' AS label)
  , STRUCT(5 AS seq, 'BRAND_CONSIDERATION' AS code, '브랜드 고려도 향상' AS label)
  , STRUCT(6 AS seq, 'TRAFFIC' AS code, '방문 유도' AS label)
  , STRUCT(7 AS seq, 'VIDEO_VIEWS' AS code, '동영상 재생' AS label)
  , STRUCT(8 AS seq, 'CATALOG_SALES' AS code, '카탈로그 프로모션' AS label)
  , STRUCT(9 AS seq, 'PRODUCT_SALES' AS code, '상품 판매' AS label)
  , STRUCT(10 AS seq, 'ENGAGEMENT' AS code, '상호작용' AS label)
  , STRUCT(11 AS seq, 'LEAD_GENERATION' AS code, '잠재 고객 수집' AS label)
  , STRUCT(12 AS seq, 'SHOP_PURCHASES' AS code, '상품 홍보' AS label)
  , STRUCT(13 AS seq, 'RF_APP_INSTALL' AS code, '앱 설치 (R&F)' AS label)
  , STRUCT(14 AS seq, 'RF_ENGAGEMENT' AS code, '상호작용 (R&F)' AS label)
  , STRUCT(15 AS seq, 'RF_REACH' AS code, '도달 (R&F)' AS label)
  , STRUCT(16 AS seq, 'TOPVIEW_REACH' AS code, '예약형 TopView' AS label)
  , STRUCT(17 AS seq, 'RF_TRAFFIC' AS code, '방문 유도 (R&F)' AS label)
  , STRUCT(18 AS seq, 'RF_VIDEO_VIEW' AS code, '동영상 재생 (R&F)' AS label)
])
{%- endmacro %}

{% macro tiktok_ads__shopping_ads_type_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'VIDEO' AS code, '동영상 쇼핑 광고' AS label)
  , STRUCT(1 AS seq, 'LIVE' AS code, '라이브 쇼핑 광고' AS label)
  , STRUCT(2 AS seq, 'PRODUCT_SHOPPING_ADS' AS code, '상품 쇼핑 광고' AS label)
  , STRUCT(3 AS seq, 'CATALOG_LISTING_ADS' AS code, '카탈로그 상품 목록 광고' AS label)
  , STRUCT(4 AS seq, 'UNSET' AS code, '설정되지 않음' AS label)
])
{%- endmacro %}

{% macro tiktok_ads__product_source_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'UNSET' AS code, '설정되지 않음' AS label)
  , STRUCT(1 AS seq, 'CATALOG' AS code, '상품 카탈로그' AS label)
  , STRUCT(2 AS seq, 'STORE' AS code, 'TikTok Shop' AS label)
  , STRUCT(3 AS seq, 'SHOWCASE' AS code, 'TikTok 쇼케이스' AS label)
])
{%- endmacro %}

{% macro tiktok_ads__promotion_type_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'APP_ANDROID' AS code, '안드로이드 앱' AS label)
  , STRUCT(1 AS seq, 'APP_IOS' AS code, 'iOS 앱' AS label)
  , STRUCT(2 AS seq, 'MINI_APP' AS code, 'Minis 시리즈' AS label)
  , STRUCT(3 AS seq, 'MINI_GAME' AS code, 'Minis 미니게임' AS label)
  , STRUCT(4 AS seq, 'GAME' AS code, '게임' AS label)
  , STRUCT(5 AS seq, 'WEBSITE' AS code, '랜딩 페이지' AS label)
  , STRUCT(6 AS seq, 'LEAD_GENERATION' AS code, '인스턴트 양식' AS label)
  , STRUCT(7 AS seq, 'LEAD_GEN_CLICK_TO_TT_DIRECT_MESSAGE' AS code, '다이렉트 메시지' AS label)
  , STRUCT(8 AS seq, 'LEAD_GEN_CLICK_TO_SOCIAL_MEDIA_APP_MESSAGE' AS code, '메시징 앱' AS label)
  , STRUCT(9 AS seq, 'LEAD_GEN_CLICK_TO_CALL' AS code, '전화 통화' AS label)
  , STRUCT(10 AS seq, 'WEBSITE_OR_DISPLAY' AS code, '노출 페이지' AS label)
  , STRUCT(11 AS seq, 'TIKTOK_SHOP' AS code, 'TikTok Shop' AS label)
  , STRUCT(12 AS seq, 'VIDEO_SHOPPING' AS code, '동영상 쇼핑' AS label)
  , STRUCT(13 AS seq, 'LIVE_SHOPPING' AS code, '라이브 쇼핑' AS label)
  , STRUCT(14 AS seq, 'PSA_PRODUCT' AS code, '상품 쇼핑 광고' AS label)
  , STRUCT(15 AS seq, 'myTracker' AS code, 'myTracker' AS label)
])
{%- endmacro %}

{% macro tiktok_ads__optimization_event_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'ACTIVE' AS code, '앱 설치' AS label)
  , STRUCT(1 AS seq, 'ACTIVE_PAY' AS code, '앱 결제 완료' AS label)
  , STRUCT(2 AS seq, 'ACTIVE_REGISTER' AS code, '앱 회원가입' AS label)
  , STRUCT(3 AS seq, 'ADD_TO_WISHLIST' AS code, '위시리스트 추가' AS label)
  , STRUCT(4 AS seq, 'COMPLETE_TUTORIAL' AS code, '튜토리얼 완료' AS label)
  , STRUCT(5 AS seq, 'CREATE_GAMEROLE' AS code, '게임 캐릭터 생성' AS label)
  , STRUCT(6 AS seq, 'CREATE_GROUP' AS code, '게임 팀 생성' AS label)
  , STRUCT(7 AS seq, 'IN_APP_AD_CLICK' AS code, '앱 내 광고 클릭' AS label)
  , STRUCT(8 AS seq, 'IN_APP_AD_IMPR' AS code, '앱 내 광고 노출' AS label)
  , STRUCT(9 AS seq, 'IN_APP_CART' AS code, '앱 내 장바구니 추가' AS label)
  , STRUCT(10 AS seq, 'IN_APP_DETAIL_UV' AS code, '콘텐츠 조회' AS label)
  , STRUCT(11 AS seq, 'JOIN_GROUP' AS code, '게임 팀 가입' AS label)
  , STRUCT(12 AS seq, 'LAUNCH_APP' AS code, '앱 실행' AS label)
  , STRUCT(13 AS seq, 'LIVE_CLICK_PRODUCT_ACTION' AS code, '라이브 상품 링크 클릭' AS label)
  , STRUCT(14 AS seq, 'SUBSCRIBE' AS code, '구독' AS label)
  , STRUCT(15 AS seq, 'UPDATE_LEVEL' AS code, '레벨 달성' AS label)
  , STRUCT(16 AS seq, 'DAY7_RETENTION' AS code, '7일 잔존' AS label)
  , STRUCT(17 AS seq, 'PREFERRED_LEAD' AS code, '선호 잠재 고객' AS label)
  , STRUCT(18 AS seq, 'ADD_BILLING' AS code, '결제 정보 추가' AS label)
  , STRUCT(19 AS seq, 'BUTTON' AS code, '버튼 클릭' AS label)
  , STRUCT(20 AS seq, 'CONSULT' AS code, '상담 요청' AS label)
  , STRUCT(21 AS seq, 'DOWNLOAD_START' AS code, '다운로드' AS label)
  , STRUCT(22 AS seq, 'FORM' AS code, '잠재 고객 양식 제출' AS label)
  , STRUCT(23 AS seq, 'INITIATE_ORDER' AS code, '결제 절차 시작' AS label)
  , STRUCT(24 AS seq, 'ON_WEB_ADD_TO_WISHLIST' AS code, '웹 위시리스트 추가' AS label)
  , STRUCT(25 AS seq, 'ON_WEB_CART' AS code, '웹 장바구니 추가' AS label)
  , STRUCT(26 AS seq, 'ON_WEB_DETAIL' AS code, '웹 콘텐츠 조회' AS label)
  , STRUCT(27 AS seq, 'ON_WEB_ORDER' AS code, '웹 주문 완료' AS label)
  , STRUCT(28 AS seq, 'ON_WEB_REGISTER' AS code, '웹 회원가입 완료' AS label)
  , STRUCT(29 AS seq, 'ON_WEB_SEARCH' AS code, '웹 검색' AS label)
  , STRUCT(30 AS seq, 'ON_WEB_SUBSCRIBE' AS code, '웹 구독' AS label)
  , STRUCT(31 AS seq, 'SHOPPING' AS code, '구매 완료' AS label)
])
{%- endmacro %}

{% macro tiktok_ads__optimization_goal_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'CLICK' AS code, '클릭 수' AS label)
  , STRUCT(1 AS seq, 'CONVERT' AS code, '전환' AS label)
  , STRUCT(2 AS seq, 'INSTALL' AS code, '앱 설치' AS label)
  , STRUCT(3 AS seq, 'IN_APP_EVENT' AS code, '앱 내 이벤트 최적화' AS label)
  , STRUCT(4 AS seq, 'SHOW' AS code, '노출 수' AS label)
  , STRUCT(5 AS seq, 'VIDEO_VIEW' AS code, '동영상 재생' AS label)
  , STRUCT(6 AS seq, 'REACH' AS code, '도달 수' AS label)
  , STRUCT(7 AS seq, 'LEAD_GENERATION' AS code, '잠재 고객 생성' AS label)
  , STRUCT(8 AS seq, 'LEADS' AS code, '잠재 고객 확보' AS label)
  , STRUCT(9 AS seq, 'WEBSITE_ENGAGEMENT' AS code, '웹사이트 상호작용' AS label)
  , STRUCT(10 AS seq, 'CONVERSATION' AS code, '메시지 대화' AS label)
  , STRUCT(11 AS seq, 'FOLLOWERS' AS code, '계정 팔로워 확보' AS label)
  , STRUCT(12 AS seq, 'PROFILE_VIEWS' AS code, '프로필 방문' AS label)
  , STRUCT(13 AS seq, 'PAGE_VISIT' AS code, '페이지 방문' AS label)
  , STRUCT(14 AS seq, 'VALUE' AS code, '가치 또는 총매출' AS label)
  , STRUCT(15 AS seq, 'AUTOMATIC_VALUE_OPTIMIZATION' AS code, '자동 가치 최적화' AS label)
  , STRUCT(16 AS seq, 'GMV' AS code, '총상품거래액(GMV) 필터' AS label)
  , STRUCT(17 AS seq, 'PURCHASES' AS code, '구매 최적화 필터' AS label)
  , STRUCT(18 AS seq, 'INITIATE_CHECKOUTS' AS code, '결제 시작 최적화 필터' AS label)
  , STRUCT(19 AS seq, 'MT_LIVE_ROOM' AS code, '라이브 시청자 체류 시간' AS label)
  , STRUCT(20 AS seq, 'PRODUCT_CLICK_IN_LIVE' AS code, '라이브 중 상품 링크 클릭 수' AS label)
  , STRUCT(21 AS seq, 'ENGAGED_VIEW' AS code, '6초 시청' AS label)
  , STRUCT(22 AS seq, 'ENGAGED_VIEW_FIFTEEN' AS code, '15초 시청' AS label)
  , STRUCT(23 AS seq, 'TRAFFIC_LANDING_PAGE_VIEW' AS code, '랜딩 페이지 조회' AS label)
  , STRUCT(24 AS seq, 'CONVERSION_LEADS' AS code, '잠재 고객 전환' AS label)
  , STRUCT(25 AS seq, 'DESTINATION_VISIT' AS code, '목표 페이지 방문' AS label)
  , STRUCT(26 AS seq, 'PREFERRED_LEAD' AS code, '선호 조건에 맞는 잠재 고객' AS label)
])
{%- endmacro %}

{% macro tiktok_ads__ad_type_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'Search' AS code, '검색 광고' AS label)
  , STRUCT(1 AS seq, 'In-Feed' AS code, '인피드 광고' AS label)
  , STRUCT(2 AS seq, 'TikTok Ad Network' AS code, '틱톡 광고 네트워크' AS label)
])
{%- endmacro %}
