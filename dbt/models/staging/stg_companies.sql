{{ config(
    materialized='view',
    schema='staging',
) }}

SELECT
    company_id,
    company_name,
    stock_symbol,
    sector_id,
    sector_name,
    _loaded_at

FROM raw.companies