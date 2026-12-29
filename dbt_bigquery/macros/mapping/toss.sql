{% macro toss__exposure_status_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'UNEXPOSURE' AS code, '미노출' AS label)
  , STRUCT(1 AS seq, 'EXPOSURE_WAITING' AS code, '노출 대기' AS label)
  , STRUCT(2 AS seq, 'EXPOSURE' AS code, '노출 중' AS label)
  , STRUCT(3 AS seq, 'EXPOSURE_FINISHED' AS code, '노출 종료' AS label)
])
{%- endmacro %}

{% macro toss__delivery_type_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'NORMAL' AS code, '일반배송' AS label)
  , STRUCT(1 AS seq, 'PREFERRED_DATE' AS code, '희망일배송' AS label)
  , STRUCT(2 AS seq, 'ARRIVAL_GUARANTEED' AS code, '도착보장' AS label)
  , STRUCT(3 AS seq, 'NO_DELIVERY' AS code, '배송없음' AS label)
])
{%- endmacro %}

{% macro toss__item_status_mapping() -%}
SELECT *
FROM UNNEST([
    STRUCT(0 AS seq, 'SOLD_OUT' AS code, '품절' AS label)
  , STRUCT(1 AS seq, 'PENALTY' AS code, '판매제한' AS label)
  , STRUCT(2 AS seq, 'SELLING' AS code, '판매중' AS label)
  , STRUCT(3 AS seq, 'WAITING_FOR_SALE' AS code, '판매대기' AS label)
  , STRUCT(4 AS seq, 'REVISION_REQUIRED' AS code, '수정요청' AS label)
  , STRUCT(5 AS seq, 'REJECTED' AS code, '판매불가' AS label)
  , STRUCT(6 AS seq, 'INSPECTING' AS code, '검수중' AS label)
])
{%- endmacro %}
