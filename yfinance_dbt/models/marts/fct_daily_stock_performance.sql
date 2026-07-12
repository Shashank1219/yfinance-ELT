with metrics as (
    select * from {{ ref('int_stock_metrics') }} m
),

company as (
    select * from {{ ref('dim_company') }} c
),

fct as (
    select
        m.ticker,
        c.company_name,
        m.trade_date,
        m.open,
        m.high,
        m.low,
        m.close,
        m.volume,
        m.daily_return,
        m.trading_volume_usd,
        m.moving_avg_20d,
        m.moving_avg_50d,
        m.volatility_20d
    from metrics m
    left join company c
        on m.ticker = c.ticker
)

select * from fct