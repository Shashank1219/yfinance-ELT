with tickers as (
    select distinct ticker
    from {{ ref('stg_stocks') }}
),

dim_company as (
    select
        ticker,
        case ticker
            when 'AAPL' then 'Apple Inc.'
            when 'MSFT' then 'Microsoft Corporation'
            when 'GOOGL' then 'Alphabet Inc.'
            when 'AMZN' then 'Amazon.com Inc.'
            when 'NVDA' then 'NVIDIA Corporation'
            else ticker
        end as company_name
    from tickers
)

select * from dim_company