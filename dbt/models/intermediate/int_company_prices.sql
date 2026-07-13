{{ config(
    materialized='view'
) }}

SELECT
    sp.trade_date,

    sc.company_id,
    sc.stock_symbol,
    sc.company_name,
    sc.sector_id,
    sc.sector_name,

    sp.no_of_transactions,
    sp.opening_price,
    sp.closing_price,
    sp.max_price,
    sp.min_price,

    sp.previous_closing,
    sp.difference_rs,
    sp.percent_change,

    sp.volume,
    sp.amount,
    sp.ltv,

    sp.as_of_date,
    sp.as_of_date_string,
    sp.data_type,

    sp._loaded_at

FROM {{ ref('stg_share_prices') }} sp
INNER JOIN {{ ref('stg_companies') }} sc
    ON sp.stock_symbol = sc.stock_symbol