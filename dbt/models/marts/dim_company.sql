{{ config(
    materialized='table'
) }}

SELECT
    company_id,
    stock_symbol,
    company_name,
    sector_id,
    sector_name

FROM {{ ref('stg_companies') }}