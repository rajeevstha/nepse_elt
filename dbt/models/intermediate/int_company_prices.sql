{{ config(
    materialized='view'
) }}

SELECT
    sp.trade_date,

    sc.company_sk,
    sc.company_id,
    sp.stock_symbol,
    COALESCE(sc.company_name, sp.company_name) AS company_name,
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
LEFT JOIN {{ ref('dim_company') }} sc
    ON sp.stock_symbol = sc.stock_symbol
   AND sp.trade_date >= sc.valid_from::date
   AND sp.trade_date < sc.valid_to::date