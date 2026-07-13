{{ config(
    materialized='view'
) }}

WITH ranked AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY stock_symbol
            ORDER BY trade_date DESC
        ) AS rn

    FROM {{ ref('int_company_prices') }}

)

SELECT *
FROM ranked
WHERE rn = 1