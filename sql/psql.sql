-- 1. Создаем схемы для разделения слоев хранения
CREATE SCHEMA IF NOT EXISTS stage;
CREATE SCHEMA IF NOT EXISTS ods;

-- ==========================================
-- ПОТОК 1: СПРАВОЧНИК ТИКЕРОВ (DIMENSIONS)
-- ==========================================

-- Буферная таблица (очищается перед каждой заливкой)
CREATE TABLE IF NOT EXISTS stage.tickers (
    ticker VARCHAR(50),
    name TEXT,
    market VARCHAR(50),
    locale VARCHAR(50),
    active BOOLEAN,
    currency_symbol VARCHAR(20),
    currency_name TEXT,
    base_currency_symbol VARCHAR(20),
    base_currency_name TEXT
);

-- Целевая таблица с Primary Key для идемпотентного Upsert
CREATE TABLE IF NOT EXISTS ods.tickers (
    ticker VARCHAR(50) PRIMARY KEY,
    name TEXT,
    market VARCHAR(50),
    locale VARCHAR(50),
    active BOOLEAN,
    currency_symbol VARCHAR(20),
    currency_name TEXT,
    base_currency_symbol VARCHAR(20),
    base_currency_name TEXT,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- ==========================================
-- ПОТОК 2: ЕЖЕДНЕВНЫЕ СВЕЧИ / ТОРГИ (FACTS)
-- ==========================================

-- Буферная таблица для свечей
CREATE TABLE IF NOT EXISTS stage.daily_bars (
    ticker VARCHAR(50),
    trade_date DATE,
    open_price NUMERIC(18, 6),
    high_price NUMERIC(18, 6),
    low_price NUMERIC(18, 6),
    close_price NUMERIC(18, 6),
    volume NUMERIC(24, 6),
    vwap NUMERIC(18, 6),
    transactions_count BIGINT
);

-- Целевая таблица фактов с составным ключом (тикер + дата торгов)
CREATE TABLE IF NOT EXISTS ods.daily_bars (
    ticker VARCHAR(50) NOT NULL,
    trade_date DATE NOT NULL,
    open_price NUMERIC(18, 6),
    high_price NUMERIC(18, 6),
    low_price NUMERIC(18, 6),
    close_price NUMERIC(18, 6),
    volume NUMERIC(24, 6),
    vwap NUMERIC(18, 6),
    transactions_count BIGINT,
    loaded_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (ticker, trade_date)
);

-- Индекс для быстрой выборки по дате при переливе в ClickHouse
CREATE INDEX IF NOT EXISTS idx_ods_daily_bars_date ON ods.daily_bars(trade_date);

select * from ods.tickers t ;


select * from stage.tickers t ;




select distinct db.trade_date  from ods.daily_bars db order by 1 ;

select distinct db.trade_date  from stage.daily_bars db order by 1 ;




