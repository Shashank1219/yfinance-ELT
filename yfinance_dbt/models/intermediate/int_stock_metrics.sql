with stg as (
    select * from {{ ref('stg_stocks') }}
),

metrics as (
    select
        ticker,
        trade_date,
        open,
        high,
        low,
        close,
        volume,
        daily_return,
        trading_volume_usd,

        -- 20-day moving average of closing price
        avg(close) over (
            partition by ticker
            order by trade_date
            rows between 19 preceding and current row
        ) as moving_avg_20d,

        -- 50-day moving average of closing price
        avg(close) over (
            partition by ticker
            order by trade_date
            rows between 49 preceding and current row
        ) as moving_avg_50d,

        -- 20-day volatility (stddev of daily returns)
        stddev(daily_return) over (
            partition by ticker
            order by trade_date
            rows between 19 preceding and current row
        ) as volatility_20d

    from stg
)

select * from metrics