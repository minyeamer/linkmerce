{% macro toss__exposure_status_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'UNEXPOSURE', '미노출')
  , (1, 'EXPOSURE_WAITING', '노출 대기')
  , (2, 'EXPOSURE', '노출 중')
  , (3, 'EXPOSURE_FINISHED', '노출 종료')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro toss__delivery_type_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'NORMAL', '일반배송')
  , (1, 'PREFERRED_DATE', '희망일배송')
  , (2, 'ARRIVAL_GUARANTEED', '도착보장')
  , (3, 'NO_DELIVERY', '배송없음')
) AS mapping(seq, code, label)
{%- endmacro %}

{% macro toss__item_status_mapping() -%}
SELECT *
FROM (VALUES
    (0, 'SOLD_OUT', '품절')
  , (1, 'PENALTY', '판매제한')
  , (2, 'SELLING', '판매중')
  , (3, 'WAITING_FOR_SALE', '판매대기')
  , (4, 'REVISION_REQUIRED', '수정요청')
  , (5, 'REJECTED', '판매불가')
  , (6, 'INSPECTING', '검수중')
) AS mapping(seq, code, label)
{%- endmacro %}
