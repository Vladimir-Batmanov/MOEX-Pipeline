"""
Профессиональный пайплайн для ежедневного мониторинга исторических данных по акциям с Мосбиржи
DAG для Middle Data Engineer: moex_daily_pipeline

Запуск: ежедневно в 02:00 или вручную через Airflow UI
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.operators.postgres import PostgresOperator
import requests
import pandas as pd
import numpy as np
import logging
from typing import List, Dict
import time

# Настройка логирования
logger = logging.getLogger(__name__)

# Константы
SECURITIES = ['SBER', 'GAZP', 'YNDX']  # 3 акции для мониторинга
BOARD = 'TQBR'  # Режим торгов
ENGINE = 'stock'
MARKET = 'shares'
HISTORICAL_DAYS = 3650  # 10 лет для исторических данных
API_TIMEOUT = 30
MAX_RETRIES = 3
RETRY_DELAY = 5  # секунд

# Параметры DAG по умолчанию
default_args = {
    'owner': 'data-engineer',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Создание DAG
with DAG(
    dag_id='moex_daily_pipeline',
    default_args=default_args,
    description='Ежедневный мониторинг исторических данных по акциям с Мосбиржи',
    schedule_interval='0 2 * * *',  # Ежедневно в 02:00
    start_date=datetime(2025, 1, 1),
    catchup=False,  # Не запускать пропущенные DAG'и автоматически
    tags=['moex', 'stocks', 'daily', 'monitoring', 'middle-engineer'],
    max_active_runs=1,
    max_active_tasks=10,
) as dag:
    
    @task
    def extract_moex_data() -> List[Dict]:
        """
        Забор данных через MOEX API для всех акций
        При первом запуске - загружает 10 лет данных
        При последующих - загружает только недостающие данные (с последней даты в БД)
        Обработка ошибок API с повторными запросами при таймаутах
        """
        logger.info(f"Начало извлечения данных для акций: {SECURITIES}")
        
        all_data = []
        base_url = "https://iss.moex.com/iss/engines"
        
        # Определяем начальную дату для загрузки
        end_date = datetime.now().date()
        
        # Проверяем последнюю дату в базе для оптимизации
        try:
            from sqlalchemy import create_engine, text
            from airflow.hooks.base import BaseHook
            
            # Получаем connection
            try:
                conn = BaseHook.get_connection('postgres_sber_data')
            except:
                conn = BaseHook.get_connection('postgres_conn')
            
            engine = create_engine(
                f"postgresql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
            )
            
            with engine.connect() as pg_conn:
                # Проверяем наличие таблицы и последней даты
                check_query = text("""
                    SELECT MAX(trade_date) as last_date 
                    FROM moex_raw_data
                    WHERE ticker = :ticker
                """)
                
                # Определяем начальную дату для каждой акции отдельно
                start_dates = {}
                for security in SECURITIES:
                    try:
                        result = pg_conn.execute(check_query, {"ticker": security})
                        last_date = result.scalar()
                        
                        if last_date:
                            # Загружаем с последней даты + 1 день (с запасом 7 дней для надежности)
                            start_date = last_date + timedelta(days=1) - timedelta(days=7)
                            logger.info(f"Для {security} последняя дата в БД: {last_date}, загружаем с {start_date}")
                        else:
                            # Если данных нет - загружаем все данные за период (10 лет)
                            start_date = end_date - timedelta(days=HISTORICAL_DAYS)
                            logger.info(f"Для {security} данных в БД нет, загружаем все данные за {HISTORICAL_DAYS} дней с {start_date}")
                        
                        start_dates[security] = start_date
                    except Exception as e:
                        # Если таблицы нет или ошибка - загружаем все данные за период
                        start_date = end_date - timedelta(days=HISTORICAL_DAYS)
                        start_dates[security] = start_date
                        logger.warning(f"Не удалось проверить последнюю дату для {security}: {e}, загружаем с {start_date}")
            
            engine.dispose()
        except Exception as e:
            # Если не удалось проверить - загружаем все данные за период
            logger.warning(f"Не удалось проверить последние даты в БД: {e}, загружаем все данные за {HISTORICAL_DAYS} дней")
            default_start = end_date - timedelta(days=HISTORICAL_DAYS)
            start_dates = {security: default_start for security in SECURITIES}
        
        for security in SECURITIES:
            logger.info(f"Загрузка данных для {security}")
            
            # Используем оптимизированную начальную дату
            start_date = start_dates[security]
            
            # Не загружаем, если начальная дата уже больше конечной
            if start_date > end_date:
                logger.info(f"Для {security} данные актуальны, пропускаем загрузку")
                continue
            
            url = f"{base_url}/{ENGINE}/markets/{MARKET}/boards/{BOARD}/securities/{security}/candles.json"
            
            base_params = {
                'from': start_date.strftime('%Y-%m-%d'),
                'till': end_date.strftime('%Y-%m-%d'),
                'interval': 24,  # Дневные бары (24 часа)
                'limit': 500,  # Максимальное количество записей за запрос
            }
            
            logger.info(f"Запрос данных для {security} с {start_date} по {end_date}")
            
            # Пагинация: собираем все данные частями
            all_rows = []
            start_index = 0
            limit = 500
            all_data_loaded = False
            
            while not all_data_loaded:
                params = base_params.copy()
                params['start'] = start_index
                
                # Повторные попытки при ошибках
                page_success = False
                for attempt in range(MAX_RETRIES):
                    try:
                        logger.info(f"Запрос страницы для {security}: start={start_index}, limit={limit} (попытка {attempt + 1}/{MAX_RETRIES})")
                        
                        response = requests.get(url, params=params, timeout=API_TIMEOUT)
                        response.raise_for_status()
                        
                        data = response.json()
                        
                        # Проверка наличия данных
                        if 'candles' not in data or 'data' not in data['candles']:
                            logger.warning(f"Нет данных в ответе MOEX API для {security}")
                            all_data_loaded = True
                            page_success = True
                            break
                        
                        # Получаем метаданные о пагинации
                        candles_data = data['candles']
                        columns = candles_data['columns']
                        rows = candles_data['data']
                        
                        if not rows:
                            logger.info(f"Получены все данные для {security}. Всего записей: {len(all_rows)}")
                            all_data_loaded = True
                            page_success = True
                            break
                        
                        all_rows.extend(rows)
                        logger.info(f"Получено {len(rows)} записей для {security} (страница {start_index // limit + 1}, всего собрано: {len(all_rows)})")
                        
                        # Если получили меньше записей чем лимит, значит это последняя страница
                        if len(rows) < limit:
                            logger.info(f"Получены все данные для {security}. Всего записей: {len(all_rows)}")
                            all_data_loaded = True
                            page_success = True
                            break
                        
                        # Переходим к следующей странице
                        start_index += limit
                        page_success = True
                        time.sleep(0.5)  # Небольшая задержка между запросами
                        break  # Выходим из цикла попыток, чтобы перейти к следующей странице
                        
                    except (requests.exceptions.Timeout, requests.exceptions.RequestException) as e:
                        logger.warning(f"Ошибка при запросе страницы для {security} (попытка {attempt + 1}/{MAX_RETRIES}): {e}")
                        if attempt == MAX_RETRIES - 1:
                            raise
                        time.sleep(RETRY_DELAY)
                
                # Если не удалось загрузить страницу после всех попыток, прерываем
                if not page_success:
                    logger.error(f"Не удалось загрузить страницу для {security} после {MAX_RETRIES} попыток")
                    break
            
            if not all_rows:
                logger.warning(f"Не удалось получить данные для {security}")
                continue
            
            # Создаем DataFrame из всех собранных данных
            columns = data['candles']['columns']
            df = pd.DataFrame(all_rows, columns=columns)
            
            # Преобразуем колонки к нужному формату
            df = df.rename(columns={
                'begin': 'begin_ts',
                'open': 'open',
                'close': 'close',
                'high': 'high',
                'low': 'low',
                'volume': 'volume',
            })
            
            # Обрабатываем временные метки
            if 'begin_ts' in df.columns:
                ts = pd.to_datetime(df['begin_ts'])
                df['trade_date'] = ts.values  # DateTime вместо Date для ClickHouse
                df['ticker'] = security
                
                # Статистика по датам
                min_date = df['trade_date'].min()
                max_date = df['trade_date'].max()
                unique_dates = df['trade_date'].nunique()
                
                logger.info(f"✅ {security}: получено {len(df)} записей за период {min_date} - {max_date} ({unique_dates} уникальных дат)")
                
                # Преобразуем DataFrame в список словарей для XCom
                for _, row in df.iterrows():
                    all_data.append({
                        'ticker': str(row['ticker']),
                        'trade_date': str(row['trade_date']),
                        'open': float(row['open']) if pd.notna(row['open']) else None,
                        'high': float(row['high']) if pd.notna(row['high']) else None,
                        'low': float(row['low']) if pd.notna(row['low']) else None,
                        'close': float(row['close']) if pd.notna(row['close']) else None,
                        'volume': int(row['volume']) if pd.notna(row['volume']) else 0,
                    })
            else:
                logger.warning(f"⚠️ {security}: не удалось обработать временные метки, пропущено {len(df)} записей")
        
        # Итоговая статистика
        logger.info("=" * 60)
        logger.info("ИТОГОВАЯ СТАТИСТИКА ЗАГРУЗКИ ДАННЫХ")
        logger.info("=" * 60)
        logger.info(f"Всего извлечено записей: {len(all_data)}")
        
        # Статистика по акциям
        from collections import Counter
        ticker_counts = Counter([record['ticker'] for record in all_data])
        years = HISTORICAL_DAYS / 365
        for ticker, count in ticker_counts.items():
            logger.info(f"  - {ticker}: {count} записей (~{count / years:.0f} дней за {years:.0f} лет)")
        
        # Ожидаемое количество (250 торговых дней в год × 10 лет × 3 акции)
        expected_total = 250 * 10 * len(SECURITIES)
        percentage = (len(all_data) / expected_total * 100) if expected_total > 0 else 0
        logger.info(f"Ожидалось: ~{expected_total} записей (250 дней/год × 10 лет × {len(SECURITIES)} акций)")
        logger.info(f"Получено: {len(all_data)} записей ({percentage:.1f}% от ожидаемого)")
        if percentage >= 85:
            logger.info("✅ Данные загружены корректно (некоторые дни могут быть без торгов)")
        else:
            logger.warning("⚠️ Возможно, не все данные загружены. Проверьте логи выше.")
        logger.info("=" * 60)
        
        return all_data
    
    @task
    def validate_raw_data(raw_data: List[Dict]) -> Dict:
        """
        Проверка качества данных (валидация)
        Проверяет наличие NULL, корректность дат, положительность цен и объемов
        """
        logger.info("Начало валидации данных")
        
        if not raw_data or len(raw_data) == 0:
            logger.warning("Получен пустой список данных для валидации")
            return {
                'valid': False,
                'total_records': 0,
                'valid_records': 0,
                'invalid_records': 0,
                'errors': ['Пустой список данных']
            }
        
        df = pd.DataFrame(raw_data)
        logger.info(f"Валидация {len(df)} записей")
        
        errors = []
        valid_records = df.copy()
        
        # 1. Проверка обязательных полей на NULL
        required_fields = ['ticker', 'trade_date', 'open', 'high', 'low', 'close', 'volume']
        null_counts = {}
        for field in required_fields:
            null_count = df[field].isna().sum()
            if null_count > 0:
                null_counts[field] = null_count
                errors.append(f"Поле {field} содержит {null_count} NULL значений")
                # Удаляем записи с NULL в обязательных полях
                valid_records = valid_records[valid_records[field].notna()]
        
        # 2. Проверка корректности дат
        try:
            valid_records['date_parsed'] = pd.to_datetime(valid_records['trade_date'])
            invalid_dates = valid_records[valid_records['date_parsed'].isna()]
            if len(invalid_dates) > 0:
                errors.append(f"Найдено {len(invalid_dates)} записей с некорректными датами")
                valid_records = valid_records[valid_records['date_parsed'].notna()]
        except Exception as e:
            errors.append(f"Ошибка при парсинге дат: {str(e)}")
        
        # 3. Проверка положительности цен и объемов
        price_fields = ['open', 'high', 'low', 'close']
        for field in price_fields:
            negative = valid_records[valid_records[field] <= 0]
            if len(negative) > 0:
                errors.append(f"Найдено {len(negative)} записей с {field} <= 0")
                valid_records = valid_records[valid_records[field] > 0]
        
        # Проверка объема
        negative_volume = valid_records[valid_records['volume'] < 0]
        if len(negative_volume) > 0:
            errors.append(f"Найдено {len(negative_volume)} записей с volume < 0")
            valid_records = valid_records[valid_records['volume'] >= 0]
        
        # 4. Проверка логики: high >= low, high >= open, high >= close, low <= open, low <= close
        logic_errors = valid_records[
            (valid_records['high'] < valid_records['low']) |
            (valid_records['high'] < valid_records['open']) |
            (valid_records['high'] < valid_records['close']) |
            (valid_records['low'] > valid_records['open']) |
            (valid_records['low'] > valid_records['close'])
        ]
        if len(logic_errors) > 0:
            errors.append(f"Найдено {len(logic_errors)} записей с нарушением логики OHLC")
            # Удаляем некорректные записи
            valid_records = valid_records[
                (valid_records['high'] >= valid_records['low']) &
                (valid_records['high'] >= valid_records['open']) &
                (valid_records['high'] >= valid_records['close']) &
                (valid_records['low'] <= valid_records['open']) &
                (valid_records['low'] <= valid_records['close'])
            ]
        
        # Удаляем вспомогательные колонки
        if 'date_parsed' in valid_records.columns:
            valid_records = valid_records.drop('date_parsed', axis=1)
        
        total_records = len(df)
        valid_count = len(valid_records)
        invalid_count = total_records - valid_count
        
        logger.info(f"Валидация завершена: {valid_count}/{total_records} записей валидны")
        if errors:
            logger.warning(f"Найдено ошибок: {len(errors)}")
            for error in errors:
                logger.warning(f"  - {error}")
        
        # Преобразуем обратно в список словарей
        valid_data = valid_records.to_dict('records')
        
        return {
            'valid': invalid_count == 0,
            'total_records': total_records,
            'valid_records': valid_count,
            'invalid_records': invalid_count,
            'errors': errors,
            'data': valid_data
        }
    
    @task
    def load_to_postgres(validation_result: Dict):
        """
        Сохранение валидированных сырых данных в PostgreSQL
        Идемпотентность: проверка дубликатов по (ticker, trade_date)
        """
        if validation_result is None:
            logger.warning("Результат валидации отсутствует (None). Возможно, тестовый запуск.")
            return
        
        if not isinstance(validation_result, dict):
            logger.error(f"Неожиданный тип результата валидации: {type(validation_result)}")
            raise ValueError(f"Результат валидации должен быть словарем, получен: {type(validation_result)}")
        
        if not validation_result.get('valid', False) or not validation_result.get('data'):
            logger.error("Невозможно загрузить данные: валидация не пройдена")
            logger.error(f"Ошибки: {validation_result.get('errors', [])}")
            raise ValueError("Данные не прошли валидацию")
        
        raw_data = validation_result['data']
        logger.info(f"Загрузка {len(raw_data)} валидированных записей в PostgreSQL")
        
        from airflow.hooks.base import BaseHook
        from sqlalchemy import create_engine, text
        
        # Используем существующее соединение или создаем новое
        try:
            conn = BaseHook.get_connection('postgres_sber_data')
        except:
            # Если соединение с другим именем не существует, используем стандартное
            conn = BaseHook.get_connection('postgres_conn')
        
        connection_string = f"postgresql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/sber_data"
        engine = create_engine(connection_string)
        
        try:
            df = pd.DataFrame(raw_data)
            
            # Преобразуем дату в правильный формат
            # Используем .values для избежания FutureWarning
            df['trade_date'] = pd.to_datetime(df['trade_date']).values
            
            # Проверка дубликатов для идемпотентности
            if len(df) > 0:
                # Проверяем существование таблицы
                with engine.connect() as pg_conn:
                    table_exists_query = text("""
                        SELECT EXISTS (
                            SELECT FROM information_schema.tables 
                            WHERE table_schema = 'public' 
                            AND table_name = 'moex_raw_data'
                        )
                    """)
                    table_exists = pg_conn.execute(table_exists_query).scalar()
                
                if table_exists:
                    # Создаем список уникальных комбинаций (ticker, trade_date) для проверки
                    df_check = df[['ticker', 'trade_date']].drop_duplicates()
                    
                    # Используем временную таблицу для проверки дубликатов
                    temp_table_name = 'temp_moex_check_' + str(int(time.time()))
                    existing = pd.DataFrame()
                    
                    with engine.connect() as pg_conn:
                        try:
                            # Создаем временную таблицу
                            df_check.to_sql(
                                temp_table_name,
                                engine,
                                if_exists='replace',
                                index=False
                            )
                            
                            # Проверяем существующие записи
                            query_check = f"""
                            SELECT DISTINCT mr.ticker, mr.trade_date
                            FROM moex_raw_data mr
                            INNER JOIN {temp_table_name} t ON mr.ticker = t.ticker AND mr.trade_date = t.trade_date
                            """
                            
                            existing = pd.read_sql(text(query_check), pg_conn)
                            
                            # Преобразуем trade_date в existing к тому же типу, что и в df
                            if len(existing) > 0:
                                existing['trade_date'] = pd.to_datetime(existing['trade_date']).values
                            
                        finally:
                            # Удаляем временную таблицу
                            try:
                                with pg_conn.begin():
                                    pg_conn.execute(text(f"DROP TABLE IF EXISTS {temp_table_name}"))
                            except:
                                pass
                    
                    if len(existing) > 0:
                        # Убираем дубликаты
                        # Убеждаемся, что типы совпадают перед merge
                        df['trade_date'] = pd.to_datetime(df['trade_date']).values
                        existing['trade_date'] = pd.to_datetime(existing['trade_date']).values
                        
                        df = df.merge(
                            existing,
                            on=['ticker', 'trade_date'],
                            how='left',
                            indicator=True
                        )
                        df = df[df['_merge'] == 'left_only'].drop('_merge', axis=1)
                        logger.info(f"После удаления дубликатов: {len(df)} новых записей")
                else:
                    logger.info("Таблица moex_raw_data не существует. Будет создана при первой вставке.")
                    existing = pd.DataFrame()
            
            if len(df) > 0:
                # Загружаем данные с обработкой конфликтов
                df.to_sql(
                    'moex_raw_data',
                    engine,
                    if_exists='append',
                    index=False,
                    method='multi',
                    chunksize=1000
                )
                logger.info(f"Успешно загружено {len(df)} записей в PostgreSQL")
            else:
                logger.info("Все записи уже существуют в базе (идемпотентность)")
                
        except Exception as e:
            logger.error(f"Ошибка при загрузке в PostgreSQL: {str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            raise
    
    @task
    def transform_data():
        """
        Трансформация данных: расчет метрик (MA7, daily_return, price_change)
        """
        logger.info("🔄 Начало трансформации данных")
        
        try:
            from airflow.hooks.base import BaseHook
            from sqlalchemy import create_engine, text
            
            # Подключение к PostgreSQL
            try:
                conn = BaseHook.get_connection('postgres_sber_data')
            except:
                conn = BaseHook.get_connection('postgres_conn')
            connection_string = f"postgresql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/sber_data"
            engine = create_engine(connection_string)
            
            with engine.begin() as pg_conn:
                # Проверяем количество записей до трансформации
                check_before = pg_conn.execute(text("""
                    SELECT COUNT(*) as count FROM moex_transformed_data
                    WHERE trade_date >= CURRENT_DATE - INTERVAL '10 years'
                """)).scalar()
                
                logger.info(f"📊 Записей в moex_transformed_data до трансформации: {check_before}")
                
                # Выполняем трансформацию
                logger.info("📈 Расчет метрик: MA(7), daily_return, price_change...")
                
                transform_query = text("""
                    INSERT INTO moex_transformed_data (
                        ticker, trade_date, open, high, low, close, volume,
                        ma_7_days, daily_return, price_change
                    )
                    SELECT 
                        ticker,
                        trade_date,
                        open,
                        high,
                        low,
                        close,
                        volume,
                        AVG(close) OVER (
                            PARTITION BY ticker 
                            ORDER BY trade_date 
                            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                        ) as ma_7_days,
                        CASE 
                            WHEN LAG(close) OVER (PARTITION BY ticker ORDER BY trade_date) > 0
                            THEN ((close - LAG(close) OVER (PARTITION BY ticker ORDER BY trade_date)) / 
                                  LAG(close) OVER (PARTITION BY ticker ORDER BY trade_date)) * 100
                            ELSE 0
                        END as daily_return,
                        close - open as price_change
                    FROM moex_raw_data
                    WHERE trade_date >= CURRENT_DATE - INTERVAL '10 years'
                    ON CONFLICT (ticker, trade_date)
                    DO UPDATE SET
                        open = EXCLUDED.open,
                        high = EXCLUDED.high,
                        low = EXCLUDED.low,
                        close = EXCLUDED.close,
                        volume = EXCLUDED.volume,
                        ma_7_days = EXCLUDED.ma_7_days,
                        daily_return = EXCLUDED.daily_return,
                        price_change = EXCLUDED.price_change,
                        updated_at = CURRENT_TIMESTAMP
                """)
                
                result = pg_conn.execute(transform_query)
                rows_affected = result.rowcount
                
            # Проверяем количество записей после трансформации (в новом соединении, т.к. предыдущее закрыто)
            with engine.connect() as pg_conn:
                check_after = pg_conn.execute(text("""
                    SELECT 
                        COUNT(*) as total_count,
                        COUNT(DISTINCT ticker) as unique_tickers,
                        MIN(trade_date) as min_date,
                        MAX(trade_date) as max_date
                    FROM moex_transformed_data
                    WHERE trade_date >= CURRENT_DATE - INTERVAL '10 years'
                """)).fetchone()
                
                if check_after:
                    count_after, tickers, min_date, max_date = check_after
                    logger.info(f"✅ Трансформация завершена: обработано {rows_affected} записей")
                    logger.info(f"📊 Таблица moex_transformed_data: {count_after} записей, {tickers} тикеров ({min_date} - {max_date})")
                else:
                    logger.info(f"✅ Трансформация завершена: обработано {rows_affected} записей")
                     
        except Exception as e:
            logger.error(f"❌ Ошибка при трансформации данных: {str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            raise
    
    @task
    def load_to_clickhouse():
        """
        Загрузка преобразованных данных в ClickHouse
        """
        logger.info("🚀 Начало загрузки данных в ClickHouse")
        
        try:
            import clickhouse_connect
            from airflow.hooks.base import BaseHook
            from sqlalchemy import create_engine
            
            # Подключение к PostgreSQL
            try:
                conn = BaseHook.get_connection('postgres_sber_data')
            except:
                conn = BaseHook.get_connection('postgres_conn')
            connection_string = f"postgresql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/sber_data"
            engine = create_engine(connection_string)
            pg_conn = engine.connect()
            
            # Сначала проверяем, есть ли данные в PostgreSQL
            check_query = """
            SELECT COUNT(*) as total_count,
                   MAX(trade_date) as max_date,
                   MIN(trade_date) as min_date
            FROM moex_transformed_data
            WHERE trade_date >= CURRENT_DATE - INTERVAL '10 years'
            """
            
            check_result = pd.read_sql(check_query, pg_conn)
            pg_total_count = check_result.iloc[0]['total_count']
            pg_max_date = check_result.iloc[0]['max_date']
            pg_min_date = check_result.iloc[0]['min_date']
            
            if pg_total_count == 0:
                logger.info("ℹ️ Нет данных в PostgreSQL для загрузки в ClickHouse. Пропускаем загрузку.")
                pg_conn.close()
                return
            
            logger.info(f"📊 PostgreSQL: {pg_total_count} записей ({pg_min_date} - {pg_max_date})")
            
            # Подключение к ClickHouse
            clickhouse_client = clickhouse_connect.get_client(
                host='clickhouse',
                port=8123,
                username='default',
                password='s3berCH!2025',
                database='sber_analytics'
            )
            
            # Проверяем существование таблицы и создаем, если нужно
            need_to_load = True
            try:
                table_exists_query = "EXISTS TABLE sber_analytics.moex_transformed_data"
                table_exists = clickhouse_client.query(table_exists_query).result_rows[0][0]
                
                if not table_exists:
                    logger.info("Таблица moex_transformed_data не существует. Создаем таблицу...")
                    create_table_query = """
                    CREATE TABLE IF NOT EXISTS sber_analytics.moex_transformed_data (
                        ticker String,
                        trade_date DateTime,  -- Изменено на DateTime для Superset
                        open Float64,
                        high Float64,
                        low Float64,
                        close Float64,
                        volume UInt64,
                        ma_7_days Float64,
                        daily_return Float64,
                        price_change Float64,
                        created_at DateTime DEFAULT now(),
                        updated_at DateTime DEFAULT now()
                    ) ENGINE = MergeTree()
                    ORDER BY (ticker, trade_date)
                    PARTITION BY toYYYYMM(trade_date)
                    SETTINGS index_granularity = 8192
                    """
                    clickhouse_client.command(create_table_query)
                    logger.info("Таблица moex_transformed_data создана")
                    need_to_load = True
                else:
                    # Проверяем, есть ли новые данные для загрузки
                    try:
                        ch_check_query = """
                        SELECT COUNT(*) as total_count,
                               MAX(trade_date) as max_date,
                               MIN(trade_date) as min_date
                        FROM sber_analytics.moex_transformed_data
                        WHERE trade_date >= today() - INTERVAL 10 YEAR
                        """
                        
                        ch_result = clickhouse_client.query(ch_check_query)
                        ch_row = ch_result.result_rows[0] if ch_result.result_rows else None
                        
                        if ch_row:
                            ch_total_count = ch_row[0]
                            ch_max_date = ch_row[1]
                            ch_min_date = ch_row[2]
                            
                            logger.info(f"📊 ClickHouse: {ch_total_count} записей ({ch_min_date} - {ch_max_date})")
                            
                            # Сравниваем максимальные даты (приводим к одному типу)
                            if ch_max_date and pg_max_date:
                                # Преобразуем даты к datetime для корректного сравнения
                                from datetime import datetime, date
                                if isinstance(ch_max_date, date) and not isinstance(ch_max_date, datetime):
                                    ch_max_date = datetime.combine(ch_max_date, datetime.min.time())
                                if isinstance(pg_max_date, date) and not isinstance(pg_max_date, datetime):
                                    pg_max_date = datetime.combine(pg_max_date, datetime.min.time())
                                
                                # Сравниваем даты
                                if ch_max_date >= pg_max_date:
                                    # Проверяем, совпадает ли количество записей (примерно)
                                    if abs(ch_total_count - pg_total_count) <= 10:  # Допускаем небольшую разницу
                                        logger.info(f"✅ Данные актуальны: ClickHouse {ch_total_count} записей, PostgreSQL {pg_total_count} записей")
                                        logger.info(f"✅ Последняя дата: {ch_max_date.date()} (совпадает с PostgreSQL: {pg_max_date.date()})")
                                        
                                        # Выводим финальную статистику по таблице
                                        final_stats = clickhouse_client.query("""
                                            SELECT 
                                                COUNT(*) as total_records,
                                                COUNT(DISTINCT ticker) as unique_tickers,
                                                MIN(trade_date) as min_date,
                                                MAX(trade_date) as max_date
                                            FROM sber_analytics.moex_transformed_data
                                        """)
                                        if final_stats.result_rows:
                                            stats = final_stats.result_rows[0]
                                            logger.info(f"📊 Таблица sber_analytics.moex_transformed_data: {stats[0]} записей, {stats[1]} тикеров ({stats[2]} - {stats[3]})")
                                        
                                        logger.info(f"✅ Загрузка не требуется - данные актуальны")
                                        pg_conn.close()
                                        return
                                    else:
                                        logger.info(f"⚠️ Обнаружено расхождение в количестве записей (ClickHouse: {ch_total_count}, PostgreSQL: {pg_total_count})")
                                        logger.info(f"🔄 Будет выполнена перезагрузка данных")
                                        need_to_load = True
                                else:
                                    logger.info(f"📊 Найдены новые данные: последняя дата в ClickHouse ({ch_max_date.date()}) меньше последней даты в PostgreSQL ({pg_max_date.date()})")
                                    need_to_load = True
                            else:
                                need_to_load = True
                        else:
                            logger.info("Таблица ClickHouse пуста, будет выполнена загрузка всех данных")
                            need_to_load = True
                        
                        # Если нужно загрузить - удаляем старые данные для предотвращения дублирования
                        if need_to_load:
                            logger.info("🗑️ Удаление старых данных из ClickHouse перед загрузкой...")
                            delete_query = "ALTER TABLE moex_transformed_data DELETE WHERE trade_date >= today() - INTERVAL 10 YEAR"
                            clickhouse_client.command(delete_query)

                            optimize_query = "OPTIMIZE TABLE moex_transformed_data FINAL"
                            clickhouse_client.command(optimize_query)
                            logger.info("✅ Старые данные удалены")
                            
                    except Exception as e:
                        logger.warning(f"Ошибка при проверке данных в ClickHouse: {str(e)}, продолжаем загрузку")
                        need_to_load = True
            except Exception as e:
                logger.warning(f"Ошибка при проверке/создании таблицы: {str(e)}, продолжаем загрузку")
                need_to_load = True
            
            # Если новых данных нет - выходим (этот блок не должен выполняться, но оставим для безопасности)
            if not need_to_load:
                logger.info("ℹ️ Загрузка данных не требуется")
                
                # Выводим финальную статистику по таблице
                try:
                    final_stats = clickhouse_client.query("""
                        SELECT 
                            COUNT(*) as total_records,
                            COUNT(DISTINCT ticker) as unique_tickers,
                            MIN(trade_date) as min_date,
                            MAX(trade_date) as max_date
                        FROM sber_analytics.moex_transformed_data
                    """)
                    if final_stats.result_rows:
                        stats = final_stats.result_rows[0]
                        logger.info(f"📊 Таблица sber_analytics.moex_transformed_data: {stats[0]} записей, {stats[1]} тикеров ({stats[2]} - {stats[3]})")
                except Exception as stats_error:
                    logger.warning(f"⚠️ Не удалось получить статистику по таблице: {str(stats_error)}")
                
                pg_conn.close()
                return
            
            # Читаем все данные из PostgreSQL для загрузки
            logger.info("📖 Чтение данных из PostgreSQL...")
            query = """
            SELECT 
                ticker, trade_date, open, high, low, close, volume,
                ma_7_days, daily_return, price_change,
                created_at, updated_at
            FROM moex_transformed_data
            WHERE trade_date >= CURRENT_DATE - INTERVAL '10 years'
            ORDER BY trade_date DESC
            """
            
            df = pd.read_sql(query, pg_conn)
            pg_conn.close()
            
            if len(df) == 0:
                logger.warning("⚠️ После чтения данных из PostgreSQL не найдено записей для загрузки")
                return
            
            logger.info(f"📥 Получено {len(df)} записей из PostgreSQL для загрузки в ClickHouse")
            
            # Преобразуем trade_date из date в datetime для ClickHouse
            # PostgreSQL возвращает DATE как datetime.date, а ClickHouse ожидает datetime.datetime
            df['trade_date'] = pd.to_datetime(df['trade_date']).values
            
            # Также преобразуем created_at и updated_at, если они есть
            if 'created_at' in df.columns:
                df['created_at'] = pd.to_datetime(df['created_at']).values
            if 'updated_at' in df.columns:
                df['updated_at'] = pd.to_datetime(df['updated_at']).values
            
            # Загружаем данные в ClickHouse порциями по партициям (месяцам)
            # Это необходимо, т.к. таблица партиционирована по месяцам,
            # и за 10 лет получается более 100 партиций (превышает лимит ClickHouse)
            logger.info("📦 Начало загрузки данных порциями по партициям (месяцам)")
            
            # Преобразуем trade_date в datetime для группировки по месяцам
            df['date_dt'] = pd.to_datetime(df['trade_date'])
            df['year_month'] = df['date_dt'].dt.to_period('M')
            
            # Группируем по месяцам и загружаем порциями
            total_loaded = 0
            unique_months = sorted(df['year_month'].unique())
            total_months = len(unique_months)
            logger.info(f"📅 Всего уникальных месяцев для загрузки: {total_months}")
            
            start_time = time.time()
            
            for idx, month_period in enumerate(unique_months, 1):
                month_df = df[df['year_month'] == month_period].copy()
                # Удаляем вспомогательные колонки перед загрузкой
                month_df = month_df.drop(columns=['date_dt', 'year_month'])
                
                try:
                    # Загружаем данные за месяц (одна партиция - один месяц)
                    clickhouse_client.insert_df(
                        'moex_transformed_data',
                        month_df,
                        database='sber_analytics'
                    )
                    
                    total_loaded += len(month_df)
                    
                    # Логируем прогресс каждые 20 месяцев или в ключевых точках
                    if idx % 20 == 0 or idx == total_months or idx in [1, 25, 50, 75, 100]:
                        progress_pct = (total_loaded / len(df)) * 100
                        elapsed = time.time() - start_time
                        rate = total_loaded / elapsed if elapsed > 0 else 0
                        remaining = (len(df) - total_loaded) / rate if rate > 0 else 0
                        logger.info(f"📊 {idx}/{total_months} месяцев | {total_loaded}/{len(df)} записей ({progress_pct:.1f}%) | ~{int(remaining)}с осталось")
                    
                    # Небольшая задержка между загрузками для снижения нагрузки
                    time.sleep(0.1)
                    
                except Exception as month_error:
                    logger.error(f"❌ Ошибка при загрузке данных за {month_period}: {str(month_error)}")
                    raise
            
            elapsed_total = time.time() - start_time
            logger.info(f"✅ Загрузка завершена: {total_loaded} записей за {elapsed_total:.1f}с ({total_loaded/elapsed_total:.0f} записей/с)")
            
            # Выводим финальную статистику по таблице
            try:
                final_stats = clickhouse_client.query("""
                    SELECT 
                        COUNT(*) as total_records,
                        COUNT(DISTINCT ticker) as unique_tickers,
                        MIN(trade_date) as min_date,
                        MAX(trade_date) as max_date
                    FROM sber_analytics.moex_transformed_data
                """)
                if final_stats.result_rows:
                    stats = final_stats.result_rows[0]
                    logger.info(f"📊 Таблица sber_analytics.moex_transformed_data: {stats[0]} записей, {stats[1]} тикеров ({stats[2]} - {stats[3]})")
            except Exception as stats_error:
                logger.warning(f"⚠️ Не удалось получить статистику по таблице: {str(stats_error)}")
            
        except ImportError:
            logger.error("Модуль clickhouse_connect не установлен")
            raise
        except Exception as e:
            logger.error(f"Ошибка при загрузке данных в ClickHouse: {str(e)}")
            raise
    
    # Определение зависимостей между задачами
    raw_data = extract_moex_data()
    validation = validate_raw_data(raw_data)
    load_pg = load_to_postgres(validation)
    
    # Последовательное выполнение: Extract → Validate → Load → Transform → Load Analytics
    raw_data >> validation >> load_pg >> transform_data() >> load_to_clickhouse()
