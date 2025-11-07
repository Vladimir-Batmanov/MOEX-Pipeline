-- Таблицы для пайплайна moex_daily_pipeline
-- Поддержка нескольких акций: SBER, GAZP, YNDX

-- Таблица для сырых данных (дневные бары)
CREATE TABLE IF NOT EXISTS moex_raw_data (
    id SERIAL PRIMARY KEY,
    ticker VARCHAR(10) NOT NULL,
    trade_date DATE NOT NULL,
    open DECIMAL(12, 4) NOT NULL,
    high DECIMAL(12, 4) NOT NULL,
    low DECIMAL(12, 4) NOT NULL,
    close DECIMAL(12, 4) NOT NULL,
    volume BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(ticker, trade_date)
);

-- Индексы для оптимизации запросов
CREATE INDEX IF NOT EXISTS idx_moex_raw_ticker ON moex_raw_data(ticker);
CREATE INDEX IF NOT EXISTS idx_moex_raw_trade_date ON moex_raw_data(trade_date);
CREATE INDEX IF NOT EXISTS idx_moex_raw_ticker_trade_date ON moex_raw_data(ticker, trade_date);

-- Таблица для преобразованных данных с метриками
CREATE TABLE IF NOT EXISTS moex_transformed_data (
    id SERIAL PRIMARY KEY,
    ticker VARCHAR(10) NOT NULL,
    trade_date DATE NOT NULL,
    open DECIMAL(12, 4) NOT NULL,
    high DECIMAL(12, 4) NOT NULL,
    low DECIMAL(12, 4) NOT NULL,
    close DECIMAL(12, 4) NOT NULL,
    volume BIGINT NOT NULL DEFAULT 0,
    ma_7_days DECIMAL(12, 4),  -- Скользящее среднее за 7 дней
    daily_return DECIMAL(10, 4),  -- Дневная доходность в процентах
    price_change DECIMAL(12, 4),  -- Изменение цены за день
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(ticker, trade_date)
);

-- Индексы для оптимизации запросов
CREATE INDEX IF NOT EXISTS idx_moex_transformed_ticker ON moex_transformed_data(ticker);
CREATE INDEX IF NOT EXISTS idx_moex_transformed_trade_date ON moex_transformed_data(trade_date);
CREATE INDEX IF NOT EXISTS idx_moex_transformed_ticker_trade_date ON moex_transformed_data(ticker, trade_date);

-- Функция для автоматического обновления updated_at
CREATE OR REPLACE FUNCTION update_moex_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_moex_transformed_updated_at 
    BEFORE UPDATE ON moex_transformed_data
    FOR EACH ROW
    EXECUTE FUNCTION update_moex_updated_at_column();

-- Представление для последних данных по всем акциям
CREATE OR REPLACE VIEW moex_latest_data AS
SELECT 
    ticker,
    trade_date,
    open,
    close,
    high,
    low,
    volume,
    ma_7_days,
    daily_return,
    price_change
FROM moex_transformed_data
WHERE trade_date >= CURRENT_DATE - INTERVAL '30 days'
ORDER BY ticker, trade_date DESC;

-- Представление для корреляции доходностей
CREATE OR REPLACE VIEW moex_correlation_data AS
SELECT 
    trade_date,
    MAX(CASE WHEN ticker = 'SBER' THEN daily_return END) as sber_return,
    MAX(CASE WHEN ticker = 'GAZP' THEN daily_return END) as gazp_return,
    MAX(CASE WHEN ticker = 'YNDX' THEN daily_return END) as yndx_return
FROM moex_transformed_data
WHERE trade_date >= CURRENT_DATE - INTERVAL '1 year'
    AND daily_return IS NOT NULL
GROUP BY trade_date
ORDER BY trade_date DESC;
