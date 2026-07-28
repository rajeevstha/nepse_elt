{{ config(
    materialized='view',
    schema='staging'
) }}

SELECT
    company_id,
    TRIM(company_name) AS company_name,
    UPPER(TRIM(stock_symbol)) AS stock_symbol,
    sector_id,
    TRIM(sector_name) AS sector_name,
    _loaded_at

FROM raw.companies