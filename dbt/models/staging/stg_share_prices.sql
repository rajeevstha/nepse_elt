{{ config(
    materialized='view'
) }}

SELECT
    upper(stock_symbol)                         AS stock_symbol,
    trim(company_name)                          AS company_name,

    no_of_transactions::integer                 AS no_of_transactions,

    max_price::numeric                          AS max_price,
    min_price::numeric                          AS min_price,
    opening_price::numeric                      AS opening_price,
    closing_price::numeric                      AS closing_price,

    amount::numeric                             AS amount,
    previous_closing::numeric                   AS previous_closing,
    difference_rs::numeric                      AS difference_rs,
    percent_change::numeric                     AS percent_change,

    volume::bigint                              AS volume,
    ltv::numeric                                AS ltv,

    as_of_date::timestamp                       AS as_of_date,
    as_of_date_string,

    trade_date::date                            AS trade_date,

    lower(data_type)                            AS data_type,

    _loaded_at,

    current_timestamp                           AS transformed_at

FROM raw.share_prices