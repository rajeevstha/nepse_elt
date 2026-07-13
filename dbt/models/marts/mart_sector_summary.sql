{{ config(
    materialized='table'
) }}

SELECT

    trade_date,

    sector_name,

    COUNT(*) AS companies,

    AVG(percent_change) AS avg_percent_change,

    SUM(volume) AS total_volume,

    SUM(amount) AS total_turnover,

    SUM(no_of_transactions) AS total_transactions

FROM {{ ref('fact_share_prices') }}

GROUP BY
    trade_date,
    sector_name