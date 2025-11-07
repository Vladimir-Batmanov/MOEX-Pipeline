-- Таблицы в ClickHouse для пайплайна moex_daily_pipeline
-- Создание базы данных (если не существует)
CREATE DATABASE IF NOT EXISTS sber_analytics;
USE sber_analytics;

-- Таблица для преобразованных данных с метриками (дневные бары)
-- trade_date имеет тип DateTime для корректной работы с Superset Time Grain
CREATE TABLE IF NOT EXISTS moex_transformed_data (
    ticker String,
    trade_date DateTime,  -- Изменено с Date на DateTime для Superset
    open Float64,
    high Float64,
    low Float64,
    close Float64,
    volume UInt64,
    ma_7_days Float64,  -- Скользящее среднее за 7 дней
    daily_return Float64,  -- Дневная доходность в процентах
    price_change Float64,  -- Изменение цены за день
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (ticker, trade_date)
PARTITION BY toYYYYMM(trade_date)
SETTINGS index_granularity = 8192;

-- Материализованное представление для агрегированной статистики по месяцам и тикерам
CREATE MATERIALIZED VIEW IF NOT EXISTS moex_monthly_stats_mv
ENGINE = SummingMergeTree()
ORDER BY (ticker, year, month)
AS SELECT
    ticker,
    toYear(trade_date) as year,
    toMonth(trade_date) as month,
    count() as days_count,
    avg(close) as avg_monthly_price,
    min(low) as min_monthly_price,
    max(high) as max_monthly_price,
    sum(volume) as total_monthly_volume,
    avg(daily_return) as avg_monthly_return,
    stddevPop(daily_return) as monthly_volatility,
    max(high) - min(low) as monthly_range
FROM moex_transformed_data
GROUP BY ticker, year, month;

-- Материализованное представление для корреляции доходностей
CREATE MATERIALIZED VIEW IF NOT EXISTS moex_correlation_mv
ENGINE = ReplacingMergeTree()
ORDER BY (trade_date)
AS SELECT
    trade_date,
    argMaxState(CASE WHEN ticker = 'SBER' THEN daily_return END, updated_at) as sber_return_state,
    argMaxState(CASE WHEN ticker = 'GAZP' THEN daily_return END, updated_at) as gazp_return_state,
    argMaxState(CASE WHEN ticker = 'YNDX' THEN daily_return END, updated_at) as yndx_return_state
FROM moex_transformed_data
WHERE daily_return IS NOT NULL
GROUP BY trade_date;

-- VIEW для агрегированных данных по дням (для Superset)
-- Теперь trade_date уже DateTime, поэтому просто используем toStartOfDay
CREATE VIEW IF NOT EXISTS moex_daily_aggregated AS
SELECT 
    toStartOfDay(trade_date) AS dt,
    ticker,
    SUM(volume) AS total_volume,
    AVG(close) AS avg_close,
    AVG(daily_return) AS avg_daily_return,
    MIN(low) AS min_price,
    MAX(high) AS max_price,
    AVG(open) AS avg_open
FROM moex_transformed_data
GROUP BY toStartOfDay(trade_date), ticker;
