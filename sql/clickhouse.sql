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


CREATE TABLE IF NOT EXISTS dwh.dm_crypto_analytics
(
    ticker LowCardinality(String),
    currency_name String,
    base_currency_symbol LowCardinality(String),
    trade_date Date,
    close_price Float64,
    turnover_usd Float64,
    transactions_count UInt64,
    daily_return_pct Float64,
    volatility_pct Float64,
    ma_7d_close Float64,           -- Скользящее среднее цены за 7 дней
    mtd_turnover_usd Float64,      -- Накопительный оборот с начала месяца (MTD)
    prev_day_close Float64,        -- Цена закрытия предыдущего дня
    loaded_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(loaded_at)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (ticker, trade_date);




SELECT trade_date, close_price, ma_7d_close, mtd_turnover_usd, ma_7d_close-close_price as diff
FROM dwh.dm_crypto_analytics FINAL
WHERE ticker = 'X:BTCUSD'
ORDER BY trade_date;



SELECT count(*)
FROM dwh.dm_crypto_analytics FINAL
