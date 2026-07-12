with source as (
    select * from {{ source('yfinance_raw', 'stocks_raw') }}
),

stage_stocks as (
    select
        ticker,
        date as trade_date,
        open,
        high,
        low,
        close,
        volume,
        daily_return,
        trading_volume_usd
    from source
    where ticker is not null
      and date is not null
)

select * from stage_stocks