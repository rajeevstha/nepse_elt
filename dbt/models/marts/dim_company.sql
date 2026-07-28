{{ config(
    materialized='table'
) }}

SELECT
    -- Primary Key generated in intermediate layer
    company_key,
    
    -- Upstream lineage attribute
    source_company_id AS company_id,
    
    -- Normalized & deduplicated company attributes
    company_name,
    stock_symbol,
    sector_id,
    sector_name,
    _loaded_at

FROM {{ ref('int_companies_deduplicated') }}