{{ config(
    materialized='view'
) }}

WITH source_stg AS (
    SELECT * FROM {{ ref('stg_companies') }}
),

normalized AS (
    SELECT
        company_id,
        company_name,
        stock_symbol,
        sector_id,
        sector_name,
        _loaded_at,

        -- Standardize string: lowercase, remove NEPSE legal suffixes & special chars
        REGEXP_REPLACE(
            LOWER(
                REGEXP_REPLACE(
                    company_name, 
                    '\b(company limited|micro insurance limited|bittiya sanstha limited|laghubitta bittiya sanstha|limited|corp|inc)\b', 
                    '', 
                    'gi'
                )
            ), 
            '[^a-z0-9]', '', 'g'
        ) AS normalized_company_name
    FROM source_stg
),

hashed AS (
    SELECT
        *,
        -- Replacing dbt_utils with standard SQL MD5
        MD5(normalized_company_name) AS company_key
    FROM normalized
),

deduplicated AS (
    SELECT
        company_key,
        company_id AS source_company_id,
        company_name,
        stock_symbol,
        sector_id,
        sector_name,
        _loaded_at,

        ROW_NUMBER() OVER (
            PARTITION BY company_key
            ORDER BY
                CASE WHEN sector_name IS NOT NULL THEN 1 ELSE 2 END,
                _loaded_at DESC NULLS LAST,
                company_id DESC
        ) AS row_num
    FROM hashed
)

SELECT
    company_key,
    source_company_id,
    company_name,
    stock_symbol,
    sector_id,
    sector_name,
    _loaded_at
FROM deduplicated
WHERE row_num = 1