# Архитектура MOEX Pipeline

## Общая схема

```
┌─────────────┐
│ MOEX ISS API│ (Источник данных)
└──────┬──────┘
       │
       ▼
┌─────────────────────────────────┐
│  Apache Airflow (Оркестрация)   │
│  - extract_moex_data            │
│  - validate_raw_data            │
│  - load_to_postgres             │
│  - transform_data               │
│  - load_to_clickhouse           │
└──────┬──────────────────────────┘
       │
       ├─────────────────┬──────────────────┐
       ▼                 ▼                  ▼
┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│ PostgreSQL  │  │ PostgreSQL  │  │ ClickHouse  │
│ moex_raw_   │  │ moex_trans- │  │ sber_analyt-│
│   data      │  │ formed_data │  │ ics.moex_   │
│             │  │             │  │ transformed │
│ (Сырые      │  │(С метриками)│  │ _data       │
│  данные)    │  │             │  │             │
│             │  │             │  │ (Аналитика) │
└─────────────┘  └─────────────┘  └──────┬──────┘
                                          │
                                          ▼
                                   ┌─────────────┐
                                   │  Superset   │
                                   │ (Визуализа- │
                                   │   ция)      │
                                   └─────────────┘
```

## Компоненты системы

### 1. Источник данных: MOEX ISS API

**Описание:** Публичный API Московской биржи для получения исторических данных по акциям.

**Данные:**
- Тикеры: `SBER`, `GAZP`, `YNDX`
- Период: последние 10 лет (при первом запуске)
- Формат: дневные бары (OHLC + volume)
- API: `https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities/{ticker}/candles.json`

### 2. Apache Airflow (Оркестрация)

**Версия:** 2.8.0  
**Использование:** Управление ETL-процессом, расписание, мониторинг

**DAG: `moex_daily_pipeline`**

Задачи в порядке выполнения:

1. **extract_moex_data**
   - Запрос данных через MOEX API
   - Обработка пагинации
   - Повторные попытки при ошибках (3 попытки)
   - Инкрементальная загрузка (только новые данные)

2. **validate_raw_data**
   - Проверка NULL значений
   - Валидация дат
   - Проверка логики OHLC
   - Фильтрация некорректных записей

3. **load_to_postgres**
   - Сохранение в `moex_raw_data`
   - Проверка дубликатов (идемпотентность)
   - UNIQUE constraint: `(ticker, trade_date)`

4. **transform_data**
   - Расчет метрик:
     - `ma_7_days`: скользящее среднее за 7 дней
     - `daily_return`: дневная доходность в %
     - `price_change`: изменение цены за день
   - Сохранение в `moex_transformed_data`
   - UPSERT логика (ON CONFLICT DO UPDATE)

5. **load_to_clickhouse**
   - Удаление старых данных
   - Загрузка в ClickHouse
   - Оптимизация таблицы

**Расписание:** Ежедневно в 02:00 UTC (`0 2 * * *`)

### 3. PostgreSQL (Оперативное хранилище)

**Версия:** 15-alpine  
**Базы данных:**
- `airflow` - метаданные Airflow
- `sber_data` - данные пайплайна

**Таблицы:**

#### `moex_raw_data` (Сырые данные)
```sql
- ticker VARCHAR(10)
- trade_date DATE
- open, high, low, close DECIMAL(12,4)
- volume BIGINT
- UNIQUE(ticker, trade_date)
```

#### `moex_transformed_data` (Преобразованные данные)
```sql
- ticker VARCHAR(10)
- trade_date DATE
- open, high, low, close DECIMAL(12,4)
- volume BIGINT
- ma_7_days DECIMAL(12,4)      -- Скользящее среднее
- daily_return DECIMAL(10,4)    -- Дневная доходность
- price_change DECIMAL(12,4)    -- Изменение цены
- UNIQUE(ticker, trade_date)
```

**Подключение:**
- Host: `postgres` (внутри Docker сети)
- Port: `5432`
- User: `airflow`
- Password: `airflow`

### 4. ClickHouse (Аналитическое хранилище)

**Версия:** latest  
**База данных:** `sber_analytics`

**Таблица: `moex_transformed_data`**
```sql
ENGINE = MergeTree()
ORDER BY (ticker, trade_date)
PARTITION BY toYYYYMM(trade_date)
```

**Особенности:**
- Колоночное хранение для быстрых агрегаций
- Партиционирование по месяцам
- Высокая производительность для аналитических запросов

**Подключение:**
- Host: `clickhouse`
- HTTP Port: `8123`
- Native Port: `9000`
- User: `default`
- Password: `s3berCH!2025`

### 5. Apache Superset (Визуализация)

**Версия:** 3.1.3  
**Назначение:** Создание дашбордов и графиков для анализа данных

**Подключение к ClickHouse:**
- URI: `clickhouse://default:s3berCH%212025@clickhouse:8123/sber_analytics`
- Драйвер: `clickhouse-connect`

## Поток данных

### Этап 1: Extract (Извлечение)
```
MOEX API → extract_moex_data()
Результат: JSON с дневными барами
```

### Этап 2: Validate (Валидация)
```
extract_moex_data() → validate_raw_data()
Результат: Валидные данные, некорректные отфильтрованы
```

### Этап 3: Load Raw (Загрузка сырых данных)
```
validate_raw_data() → load_to_postgres()
→ PostgreSQL.moex_raw_data
Операция: INSERT с проверкой дубликатов
```

### Этап 4: Transform (Трансформация)
```
moex_raw_data → transform_data()
→ PostgreSQL.moex_transformed_data
Расчеты:
- ma_7_days = AVG(close) OVER (7 дней)
- daily_return = ((close - prev_close) / prev_close) * 100
- price_change = close - open
Операция: UPSERT (ON CONFLICT DO UPDATE)
```

### Этап 5: Load Analytics (Загрузка в аналитику)
```
moex_transformed_data → load_to_clickhouse()
→ ClickHouse.sber_analytics.moex_transformed_data
Операции:
1. DELETE старых данных
2. OPTIMIZE TABLE
3. INSERT новых данных
```

### Этап 6: Visualize (Визуализация)
```
ClickHouse → Superset
Создание дашбордов:
- Динамика цен
- Сравнение доходности
- Корреляция акций
```

## Идемпотентность

Все этапы идемпотентны - можно безопасно перезапускать DAG без создания дубликатов:

1. **PostgreSQL.moex_raw_data**: UNIQUE constraint `(ticker, trade_date)`
2. **PostgreSQL.moex_transformed_data**: UPSERT с `ON CONFLICT DO UPDATE`
3. **ClickHouse**: Удаление старых данных перед вставкой

## Инкрементальная загрузка

При первом запуске загружаются данные за последние 10 лет.  
При последующих запусках загружаются только новые данные (с последней даты в БД + запас 7 дней).

## Технологический стек

- **Оркестрация:** Apache Airflow 2.8.0
- **Оперативная БД:** PostgreSQL 15
- **Аналитическая БД:** ClickHouse (latest)
- **Визуализация:** Apache Superset 3.1.3
- **Контейнеризация:** Docker Compose
- **Язык:** Python 3.11

## Масштабирование

- **Текущий объем:** ~10,000 записей (3 акции × ~10 лет)
- **Ежедневный прирост:** 3 записи (по одной на акцию)
- **Производительность:** 
  - Первый запуск: ~10-15 минут
  - Ежедневный запуск: ~2-5 минут

## Безопасность

⚠️ **Для production:**
- Измените все пароли в `docker-compose.yml` и `config/clickhouse_users.xml`
- Используйте переменные окружения для секретов
- Настройте SSL для подключений к БД
- Ограничьте доступ к веб-интерфейсам

