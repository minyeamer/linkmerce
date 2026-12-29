{{
  config(
    materialized = 'table',
    schema = 'xfm_sales'
  )
}}

WITH{#

#} tos_itm_to_sbn_ids AS (
  SELECT
      item_id
    , bundle_product_ids
  FROM {{ source('relation', 'tos_itm_to_sbn_ids') }}
),{#

#} items_without_sbn_ids AS (
  SELECT
      itm.product_id
    , itm.item_id
    , itm.item_name
  FROM {{ source('toss', 'order_item') }} AS itm
  LEFT JOIN tos_itm_to_sbn_ids AS rel
    ON itm.item_id = rel.item_id
  WHERE (rel.item_id IS NULL)
    AND (itm.item_name IS NOT NULL)
    AND (itm.item_name != '')
),{#

#} auto_matched_bundle_ids AS (
  SELECT
      itm.item_id
    , map.option_id AS option_id_sbn
    , regexp_replace(
          COALESCE(sbn_opt.bundle_option_ids, CONCAT(map.option_id, ':1'))
        , '-[0-9]{4}', '', 'g'
      ) AS bundle_product_ids
  FROM items_without_sbn_ids AS itm
  INNER JOIN {{ source('sabangnet', 'mapping_name') }} AS map
    ON (map.shop_id = 'shop0583')
      AND (itm.product_id::text = map.product_id_shop)
      AND (RIGHT(map.sku_name, LENGTH(itm.item_name)) = itm.item_name)
  LEFT JOIN {{ source('sabangnet', 'option') }} AS sbn_opt
    ON map.option_id = sbn_opt.option_id
){#

#} SELECT
    item_id
  , bundle_product_ids
FROM tos_itm_to_sbn_ids{#

#} UNION ALL{#

#} SELECT
    item_id
  , bundle_product_ids
FROM (
  SELECT
      auto_matched_bundle_ids.*
    , ROW_NUMBER() OVER (
        PARTITION BY item_id
        ORDER BY
            cardinality(string_to_array(bundle_product_ids, ',')) ASC
          , option_id_sbn ASC
      ) AS item_rank
  FROM auto_matched_bundle_ids
) AS t_
WHERE item_rank = 1
