{{ config(
    materialized='table'
) }}

SELECT
    trade_date,
    stock_symbol,
    company_name,
    sector_name,
    closing_price,
    percent_change,
    volume

FROM {{ ref('fact_share_prices') }}

WHERE percent_change IS NOT NULL

ORDER BY
    trade_date DESC,
    percent_change DESC