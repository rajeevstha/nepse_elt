{% snapshot snp_companies %}

{{
    config(
        target_schema='snapshots',
        unique_key='stock_symbol',
        strategy='check',
        check_cols=['company_id', 'company_name', 'sector_id', 'sector_name'],
        invalidate_hard_deletes=True
    )
}}

SELECT
    company_id,
    company_name,
    stock_symbol,
    sector_id,
    sector_name,
    _loaded_at
FROM {{ ref('int_companies_deduplicated') }}

{% endsnapshot %}
