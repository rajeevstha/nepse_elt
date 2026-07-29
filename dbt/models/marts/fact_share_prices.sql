{{ config(
    materialized='table'
) }}

SELECT
    company_sk,
    company_id,
    stock_symbol,
    company_name,
    sector_name,

    trade_date,

    opening_price,
    closing_price,
    max_price,
    min_price,

    previous_closing,
    difference_rs,
    percent_change,

    volume,
    amount,
    no_of_transactions,
    ltv,

    as_of_date,
    data_type

FROM {{ ref('int_company_prices') }}