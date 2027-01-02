CREATE DATABASE IF NOT EXISTS dwh;

CREATE TABLE IF NOT EXISTS dwh.dm_crypto_daily
(
    ticker LowCardinality(String),
    currency_name String,
    base_currency_symbol LowCardinality(String),
    base_currency_name String,
    trade_date Date,
    open_price Decimal(18, 6),
    high_price Decimal(18, 6),
    low_price Decimal(18, 6),
    close_price Decimal(18, 6),
    volume Decimal(24, 6),
    vwap Decimal(18, 6),
    transactions_count UInt64,
    daily_return_pct Float64,      -- Дневная доходность (%)
    volatility_pct Float64,        -- Внутридневная волатильность (%)
    loaded_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(loaded_at)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (ticker, trade_date);


select ticker, avg(close_price)
from dwh.dm_crypto_daily dcd 
group by dcd.ticker order by avg(close_price) desc;



