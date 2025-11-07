# Примеры графиков для дашборда в Superset

Данные доступны в таблице `sber_analytics.moex_transformed_data` и VIEW `sber_analytics.moex_daily_aggregated`.

## ⚠️ ВАЖНО: Создание Dataset для Time Series графиков

**Для всех Time Series графиков (Line Chart, Bar Chart) необходимо:**

1. **Создать Dataset из SQL запроса:**
   - Откройте **SQL Lab** → **SQL Editor**
   - Вставьте SQL запрос
   - Нажмите **Run**
   - Нажмите **Save** (сохраните запрос)
   - При сохранении выберите опцию **"Save as dataset"** (если доступна)

2. **Или создать Dataset вручную:**
   - Перейдите в **Data** → **Datasets** → **+ Dataset**
   - Выберите базу данных: `ClickHouse SBER Analytics`
   - Выберите таблицу или используйте Custom SQL

3. **Настройка Time series column:**
   - Откройте созданный Dataset
   - Перейдите на вкладку **"Columns"**
   - Найдите колонку с датой (например, `dt` или `trade_date`)
   - Нажмите на колонку для редактирования
   - В разделе **"Time series columns"** выберите тип: `DATETIME` или `DATE`
   - Сохраните изменения

4. **Создание графика:**
   - Перейдите в **Charts** → **+ Chart**
   - Выберите ваш Dataset
   - Выберите тип графика (Time Series Line Chart и т.д.)
   - В настройках графика:
     - **Time series columns:** выберите колонку с датой (`dt`)
     - **Time Grain:** `None` (пусто!)
     - **Metrics:** выберите метрики (БЕЗ агрегации!)
     - **Dimensions:** выберите размерности

**Без Dataset Time Series графики не работают!**

---

## 📊 Доступные данные

**Таблица:** `sber_analytics.moex_transformed_data`

**Поля:**
- `ticker` - код акции (SBER, GAZP, YNDX)
- `trade_date` - дата торгов (DateTime)
- `open`, `high`, `low`, `close` - цены OHLC
- `volume` - объем торгов
- `ma_7_days` - скользящее среднее за 7 дней
- `daily_return` - дневная доходность в %
- `price_change` - изменение цены за день

---

## 1. 📈 Динамика цен закрытия (Line Chart)

**Название:** "Цены закрытия по акциям"

**Тип графика:** Time Series Line Chart

**SQL запрос:**
```sql
SELECT
    dt,
    ticker,
    avg_close AS close_price
FROM sber_analytics.moex_daily_aggregated
WHERE dt >= now() - INTERVAL 1 YEAR
ORDER BY dt
```

**Настройки в Superset:**
- **X-axis:** `dt`
- **Time Grain:** `None` (пусто!)
- **Metrics:** `close_price` (БЕЗ AVG!)
- **Dimensions:** `ticker`
- **Chart Type:** Time Series Line Chart

**Альтернатива (прямо из таблицы):**
```sql
SELECT
    toStartOfDay(trade_date) AS dt,
    ticker,
    close
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 1 YEAR
GROUP BY toStartOfDay(trade_date), ticker, close
ORDER BY dt
```

---

## 2. 📊 OHLC график (Line Chart с несколькими линиями)

**Название:** "Цены OHLC - SBER"

**Тип графика:** Time Series Line Chart

**SQL запрос (РАБОЧИЙ ВАРИАНТ):**
```sql
SELECT
    dt,
    ticker,
    avg_open,
    max_price,
    min_price,
    avg_close
FROM sber_analytics.moex_daily_aggregated
WHERE dt >= now() - INTERVAL 3 MONTH
    AND ticker = 'SBER'
ORDER BY dt
```

**Настройки в Superset:**
- **X-axis:** `dt`
- **Time Grain:** `None` (пусто!)
- **Metrics:** 
  - `avg_open` (БЕЗ AVG/MAX!)
  - `max_price` (БЕЗ AVG/MAX!)
  - `min_price` (БЕЗ AVG/MAX!)
  - `avg_close` (БЕЗ AVG/MAX!) - добавить все 4 метрики
- **Dimensions:** (пусто)
- **Chart Type:** Time Series Line Chart

**⚠️ ВАЖНО:** 
1. Используйте поля напрямую из VIEW БЕЗ алиасов в SQL
2. В Metrics используйте имена полей из VIEW (`avg_open`, `max_price`, `min_price`, `avg_close`) БЕЗ агрегации
3. Time Grain должен быть `None` (пусто!)

**Альтернативный запрос (если нужны другие названия полей):**
```sql
SELECT
    dt,
    ticker,
    avg_open AS open_price,
    max_price AS high_price,
    min_price AS low_price,
    avg_close AS close_price
FROM sber_analytics.moex_daily_aggregated
WHERE dt >= now() - INTERVAL 3 MONTH
    AND ticker = 'SBER'
ORDER BY dt
```

**Настройки для альтернативного запроса:**
- **X-axis:** `dt`
- **Time Grain:** `None` (пусто!)
- **Metrics:** 
  - `open_price` (БЕЗ AVG/MAX!)
  - `high_price` (БЕЗ AVG/MAX!)
  - `low_price` (БЕЗ AVG/MAX!)
  - `close_price` (БЕЗ AVG/MAX!)
- **Dimensions:** (пусто)

**Если VIEW не работает, используйте запрос с подзапросом:**
```sql
SELECT
    dt,
    ticker,
    open_price,
    high_price,
    low_price,
    close_price
FROM (
    SELECT
        toStartOfDay(trade_date) AS dt,
        ticker,
        AVG(open) AS open_price,
        MAX(high) AS high_price,
        MIN(low) AS low_price,
        AVG(close) AS close_price
    FROM sber_analytics.moex_transformed_data
    WHERE trade_date >= today() - INTERVAL 3 MONTH
        AND ticker = 'SBER'
    GROUP BY toStartOfDay(trade_date), ticker
) AS aggregated_data
ORDER BY dt
```

---

## 3. 📊 Объемы торгов (Bar Chart)

**Название:** "Объемы торгов по акциям"

**Тип графика:** Time Series Bar Chart

**SQL запрос:**
```sql
SELECT
    dt,
    ticker,
    total_volume AS volume
FROM sber_analytics.moex_daily_aggregated
WHERE dt >= now() - INTERVAL 30 DAY
ORDER BY dt
```

**Настройки в Superset:**
- **X-axis:** `dt`
- **Time Grain:** `None`
- **Metrics:** `volume` (БЕЗ SUM!)
- **Dimensions:** `ticker`
- **Chart Type:** Time Series Bar Chart

---

## 4. 💹 Дневная доходность (Line Chart)

**Название:** "Дневная доходность по акциям"

**Тип графика:** Time Series Line Chart

**SQL запрос (РЕКОМЕНДУЕТСЯ - напрямую из таблицы):**
```sql
SELECT
    toStartOfDay(trade_date) AS dt,
    ticker,
    daily_return
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 6 MONTH
    AND daily_return IS NOT NULL
    AND daily_return != 0
GROUP BY toStartOfDay(trade_date), ticker, daily_return
ORDER BY dt
```

**Настройки в Superset:**

**Шаг 1: Создайте Dataset**
1. SQL Lab → SQL Editor → вставьте запрос → Run → Save (как Dataset)

**Шаг 2: Настройте Dataset**
1. Откройте Dataset → вкладка Columns
2. Найдите колонку `dt` → откройте для редактирования
3. В "Time series columns" выберите тип: `DATETIME`
4. Сохраните

**Шаг 3: Создайте Chart**
1. Charts → + Chart → выберите ваш Dataset
2. Chart Type: Time Series Line Chart
3. **Time series columns:** `dt` (выберите из списка)
4. **Time Grain:** `None` (пусто!)
5. **Metrics:** `daily_return` (БЕЗ AVG!)
6. **Dimensions:** `ticker`

**Альтернативный запрос (через VIEW, если нужен):**
```sql
SELECT
    dt,
    ticker,
    avg_daily_return AS daily_return
FROM sber_analytics.moex_daily_aggregated
WHERE dt >= now() - INTERVAL 6 MONTH
    AND avg_daily_return IS NOT NULL
    AND avg_daily_return != 0
ORDER BY dt
```

**Настройки для альтернативного запроса:**
- **X-axis:** `dt`
- **Time Grain:** `None` (пусто!)
- **Metrics:** `daily_return` (БЕЗ AVG!)
- **Dimensions:** `ticker`
- **Chart Type:** Time Series Line Chart

**⚠️ ВАЖНО:** 
- Используйте запрос напрямую из таблицы `moex_transformed_data` для более точных данных
- Фильтр `daily_return != 0` исключает нулевые значения (первая запись по каждому тикеру)
- Если используете VIEW, убедитесь, что `avg_daily_return` не NULL и не 0

---

## 5. 📉 Цена и скользящее среднее (Line Chart)

**Название:** "Цена закрытия и MA(7) - SBER"

**Тип графика:** Time Series Line Chart

**SQL запрос:**
```sql
SELECT
    toStartOfDay(trade_date) AS dt,
    ticker,
    close AS current_price,
    ma_7_days AS moving_average
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 6 MONTH
    AND ticker = 'SBER'
    AND ma_7_days IS NOT NULL
GROUP BY toStartOfDay(trade_date), ticker, close, ma_7_days
ORDER BY dt
```

**Настройки в Superset:**
- **X-axis:** `dt`
- **Time Grain:** `None`
- **Metrics:** 
  - `current_price`
  - `moving_average` (добавить вторую метрику)
- **Dimensions:** (пусто)
- **Chart Type:** Time Series Line Chart

---

## 6. 📊 Сравнение средних доходностей (Bar Chart)

**Название:** "Средняя доходность по акциям"

**Тип графика:** Bar Chart

**SQL запрос:**
```sql
SELECT
    ticker,
    avg(daily_return) AS avg_return,
    stddevPop(daily_return) AS volatility
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 3 MONTH
    AND daily_return IS NOT NULL
GROUP BY ticker
ORDER BY ticker
```

**Настройки в Superset:**
- **X-axis:** `ticker`
- **Metrics:** `avg_return`
- **Chart Type:** Bar Chart

---

## 7. 🥧 Распределение объемов (Pie Chart)

**Название:** "Доля объемов торгов по акциям"

**Тип графика:** Pie Chart

**SQL запрос:**
```sql
SELECT
    ticker,
    SUM(volume) AS total_volume
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 30 DAY
GROUP BY ticker
ORDER BY total_volume DESC
```

**Настройки в Superset:**
- **Metrics:** `total_volume`
- **Dimensions:** `ticker`
- **Chart Type:** Pie Chart

---

## 8. 📈 Тепловая карта корреляции (Heatmap)

**Название:** "Корреляция доходностей акций"

**Тип графика:** Heatmap

**SQL запрос:**
```sql
SELECT
    toYYYYMM(trade_date) AS month,
    argMax(CASE WHEN ticker = 'SBER' THEN daily_return END, updated_at) AS sber_return,
    argMax(CASE WHEN ticker = 'GAZP' THEN daily_return END, updated_at) AS gazp_return,
    argMax(CASE WHEN ticker = 'YNDX' THEN daily_return END, updated_at) AS yndx_return
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 1 YEAR
    AND daily_return IS NOT NULL
GROUP BY month
ORDER BY month
```

**Настройки в Superset:**
- **X-axis:** `month`
- **Y-axis:** (нужно создать отдельные метрики для каждой акции)
- **Chart Type:** Heatmap

**Альтернативный вариант (проще):**
```sql
SELECT
    toStartOfMonth(trade_date) AS month,
    ticker,
    avg(daily_return) AS avg_return
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 1 YEAR
    AND daily_return IS NOT NULL
GROUP BY month, ticker
ORDER BY month, ticker
```

---

## 9. 📊 Таблица последних значений (Table)

**Название:** "Последние цены и метрики"

**Тип графика:** Table

**SQL запрос:**
```sql
SELECT
    ticker,
    trade_date,
    close,
    volume,
    daily_return,
    price_change,
    ma_7_days
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 10 DAY
ORDER BY trade_date DESC, ticker
LIMIT 30
```

**Настройки в Superset:**
- **Metrics:** `close`, `volume`, `daily_return`, `price_change`, `ma_7_days`
- **Dimensions:** `ticker`, `trade_date`
- **Chart Type:** Table
- **Row limit:** 30

---

## 10. 🔢 Big Number с трендом

**Название:** "Текущая цена SBER"

**Тип графика:** Big Number with Trendline

**SQL запрос:**
```sql
SELECT
    close AS current_price
FROM sber_analytics.moex_transformed_data
WHERE ticker = 'SBER'
ORDER BY trade_date DESC
LIMIT 1
```

**Настройки в Superset:**
- **Metrics:** `current_price`
- **Chart Type:** Big Number with Trendline
- **Time comparison:** Включить для показа тренда

---

## 11. 📊 Гистограмма распределения доходности (Histogram)

**Название:** "Распределение дневной доходности SBER"

**Тип графика:** Distribution - Histogram

**SQL запрос:**
```sql
SELECT
    daily_return
FROM sber_analytics.moex_transformed_data
WHERE ticker = 'SBER'
    AND trade_date >= today() - INTERVAL 1 YEAR
    AND daily_return IS NOT NULL
```

**Настройки в Superset:**
- **Metrics:** `daily_return`
- **Chart Type:** Distribution - Histogram

---

## 12. 📈 Месячная статистика (Bar Chart)

**Название:** "Средний объем торгов по месяцам"

**Тип графика:** Bar Chart

**SQL запрос:**
```sql
SELECT
    ticker,
    toStartOfMonth(trade_date) AS month,
    avg(volume) AS avg_volume
FROM sber_analytics.moex_transformed_data
WHERE trade_date >= today() - INTERVAL 1 YEAR
GROUP BY ticker, month
ORDER BY month DESC, ticker
```

**Настройки в Superset:**
- **X-axis:** `month`
- **Metrics:** `avg_volume`
- **Dimensions:** `ticker`
- **Chart Type:** Bar Chart

---

## ⚠️ Важные замечания

### Использование VIEW `moex_daily_aggregated`

Для большинства графиков рекомендуется использовать VIEW `moex_daily_aggregated`, так как:
- Данные уже агрегированы
- Не нужно делать GROUP BY в Superset
- Time Grain должен быть `None`

### Использование таблицы напрямую

Если используете таблицу `moex_transformed_data` напрямую:
- Всегда используйте подзапрос с агрегацией
- Time Grain должен быть `None`
- Агрегация должна быть в SQL, а не в Metrics

### Пример правильного запроса с подзапросом:

```sql
SELECT
    dt,
    ticker,
    volume
FROM (
    SELECT
        toStartOfDay(trade_date) AS dt,
        ticker,
        SUM(volume) AS volume
    FROM sber_analytics.moex_transformed_data
    WHERE trade_date >= today() - INTERVAL 30 DAY
    GROUP BY toStartOfDay(trade_date), ticker
) AS aggregated_data
ORDER BY dt
```

**Настройки:**
- X-axis: `dt`
- Time Grain: `None` (пусто!)
- Metrics: `volume` (БЕЗ SUM!)
- Dimensions: `ticker`

---

## 🎨 Рекомендуемый дашборд

**Структура дашборда:**

1. **Верхний ряд:**
   - Big Number: Текущая цена SBER
   - Big Number: Текущая цена GAZP
   - Big Number: Текущая цена YNDX

2. **Средний ряд:**
   - Line Chart: Динамика цен закрытия (все акции)
   - Bar Chart: Объемы торгов (последний месяц)

3. **Нижний ряд:**
   - Line Chart: Дневная доходность
   - Line Chart: Цена и MA(7) для SBER
   - Table: Последние значения

---

## 🎨 Минималистичный CSS для дашборда

Для применения минималистичного стиля к дашборду:

1. **Откройте файл CSS:**
   - Файл находится в `config/dashboard.css`
   - Скопируйте всё содержимое файла

2. **Добавьте CSS в дашборд Superset:**
   - Откройте ваш дашборд в Superset
   - Нажмите на иконку **⚙️ Settings** (в правом верхнем углу)
   - Прокрутите вниз до раздела **"CSS"**
   - Вставьте скопированный CSS код
   - Нажмите **Save**

3. **Результат:**
   - Чистый минималистичный дизайн
   - Упрощенные цвета и шрифты
   - Убраны лишние тени и эффекты
   - Улучшена читаемость графиков

**Альтернативный способ (для всех дашбордов):**
Если вы хотите применить CSS ко всем дашбордам, можно добавить его через конфигурацию Superset, но для простоты рекомендуется использовать встроенное поле CSS в настройках каждого дашборда.

---

## 🔗 Полезные ссылки

- Подключение к ClickHouse в Superset: см. `docs/ARCHITECTURE.md`
- Решение проблем с Code 215: используйте VIEW `moex_daily_aggregated` или подзапросы

