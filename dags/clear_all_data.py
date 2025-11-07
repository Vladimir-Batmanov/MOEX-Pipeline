"""
DAG для очистки всех данных из всех таблиц
ВНИМАНИЕ: Этот DAG удаляет ВСЕ данные из таблиц!
Используйте только для тестирования или полной очистки перед новой загрузкой.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.hooks.base import BaseHook
from sqlalchemy import create_engine, text


# Параметры DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,  # Не повторяем при ошибке, чтобы не удалить данные повторно
    'retry_delay': timedelta(minutes=5),
}

# Создаем DAG
dag = DAG(
    'clear_all_data',
    default_args=default_args,
    description='⚠️ ВНИМАНИЕ: Очистка ВСЕХ данных из всех таблиц PostgreSQL и ClickHouse. Используйте только для полной очистки перед новой загрузкой!',
    schedule_interval=None,  # Только ручной запуск
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['cleanup', 'maintenance', 'dangerous'],
)


@task(dag=dag)
def clear_postgres_tables():
    """
    Очистка всех таблиц в PostgreSQL
    """
    logger = LoggingMixin().log
    
    logger.info("=" * 60)
    logger.info("НАЧАЛО ОЧИСТКИ POSTGRESQL ТАБЛИЦ")
    logger.info("=" * 60)
    
    # Получаем connection
    try:
        conn = BaseHook.get_connection('postgres_sber_data')
    except:
        try:
            conn = BaseHook.get_connection('postgres_conn')
        except:
            logger.error("Не удалось найти connection для PostgreSQL")
            raise
    
    # Создаем engine
    engine = create_engine(
        f"postgresql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    )
    
    # Список таблиц для очистки
    tables_to_clear = [
        'moex_raw_data',
        'moex_transformed_data',
        'sber_raw_data',  # Старые таблицы (на случай если есть)
        'sber_data_mart',  # Старые таблицы (на случай если есть)
    ]
    
    cleared_tables = []
    
    with engine.connect() as pg_conn:
        with pg_conn.begin():
            for table_name in tables_to_clear:
                try:
                    # Проверяем существование таблицы
                    check_query = text("""
                        SELECT EXISTS (
                            SELECT FROM information_schema.tables 
                            WHERE table_schema = 'public' 
                            AND table_name = :table_name
                        )
                    """)
                    
                    result = pg_conn.execute(check_query, {"table_name": table_name})
                    table_exists = result.scalar()
                    
                    if table_exists:
                        # Получаем количество записей перед удалением
                        count_query = text(f"SELECT COUNT(*) FROM {table_name}")
                        count_result = pg_conn.execute(count_query)
                        record_count = count_result.scalar()
                        
                        # Удаляем все данные
                        delete_query = text(f"TRUNCATE TABLE {table_name} CASCADE")
                        pg_conn.execute(delete_query)
                        
                        logger.info(f"✅ Очищена таблица {table_name}: удалено {record_count} записей")
                        cleared_tables.append((table_name, record_count))
                    else:
                        logger.info(f"⏭️  Таблица {table_name} не существует, пропускаем")
                        
                except Exception as e:
                    logger.warning(f"⚠️  Ошибка при очистке таблицы {table_name}: {e}")
                    # Продолжаем очистку других таблиц
    
    engine.dispose()
    
    # Итоговая статистика
    logger.info("=" * 60)
    logger.info("ИТОГИ ОЧИСТКИ POSTGRESQL")
    logger.info("=" * 60)
    if cleared_tables:
        total_records = sum(count for _, count in cleared_tables)
        logger.info(f"Всего очищено таблиц: {len(cleared_tables)}")
        logger.info(f"Всего удалено записей: {total_records}")
        for table_name, count in cleared_tables:
            logger.info(f"  - {table_name}: {count} записей")
    else:
        logger.info("Не было найдено таблиц для очистки")
    logger.info("=" * 60)
    
    return {
        "status": "success",
        "cleared_tables": len(cleared_tables),
        "total_records": sum(count for _, count in cleared_tables) if cleared_tables else 0
    }


@task(dag=dag)
def clear_clickhouse_tables():
    """
    Очистка всех таблиц в ClickHouse
    """
    # Импортируем clickhouse_connect только внутри функции, чтобы избежать ошибок при загрузке DAG
    import clickhouse_connect
    
    logger = LoggingMixin().log
    
    logger.info("=" * 60)
    logger.info("НАЧАЛО ОЧИСТКИ CLICKHOUSE ТАБЛИЦ")
    logger.info("=" * 60)
    
    # Создаем клиент ClickHouse (используем те же параметры, что и в основном DAG)
    # Пытаемся получить connection, но если его нет - используем прямые параметры
    try:
        try:
            conn = BaseHook.get_connection('clickhouse_sber_data')
            clickhouse_client = clickhouse_connect.get_client(
                host=conn.host,
                port=conn.port if hasattr(conn, 'port') and conn.port else 8123,
                username=conn.login if conn.login else 'default',
                password=conn.password if conn.password else '',
                database=getattr(conn, 'schema', None) or 'sber_analytics'
            )
        except:
            try:
                conn = BaseHook.get_connection('clickhouse_conn')
                clickhouse_client = clickhouse_connect.get_client(
                    host=conn.host,
                    port=conn.port if hasattr(conn, 'port') and conn.port else 8123,
                    username=conn.login if conn.login else 'default',
                    password=conn.password if conn.password else '',
                    database=getattr(conn, 'schema', None) or 'sber_analytics'
                )
            except:
                # Если connection не найден, используем прямые параметры (как в основном DAG)
                logger.info("Connection для ClickHouse не найден, используем прямые параметры подключения")
                clickhouse_client = clickhouse_connect.get_client(
                    host='clickhouse',
                    port=8123,
                    username='default',
                    password='s3berCH!2025',
                    database='sber_analytics'
                )
    except Exception as e:
        logger.error(f"Не удалось подключиться к ClickHouse: {e}")
        raise
    
    # Список таблиц для очистки (база: название_таблицы)
    tables_to_clear = [
        ('sber_analytics', 'moex_transformed_data'),
        ('sber_analytics', 'sber_data_mart'),  # Старая таблица (на случай если есть)
        ('default', 'moex_transformed_data'),  # На случай если таблица в default базе
    ]
    
    cleared_tables = []
    
    for database, table_name in tables_to_clear:
        try:
            # Проверяем существование таблицы
            table_exists = False
            try:
                # Используем EXISTS TABLE как в основном DAG
                table_exists_query = f"EXISTS TABLE {database}.{table_name}"
                try:
                    result = clickhouse_client.query(table_exists_query)
                    table_exists = result.result_rows[0][0] if result.result_rows else False
                except:
                    # Если метод query не работает, пробуем через command
                    result = clickhouse_client.command(table_exists_query)
                    table_exists = bool(result) if isinstance(result, (int, bool)) else result == 1
            except Exception as check_error:
                # Если EXISTS не работает, пробуем SELECT COUNT
                try:
                    count_query = f"SELECT COUNT(*) FROM {database}.{table_name}"
                    clickhouse_client.command(count_query)
                    table_exists = True
                except:
                    logger.debug(f"Таблица {database}.{table_name} не существует или недоступна")
                    table_exists = False
            
            if table_exists:
                # Получаем количество записей перед удалением
                try:
                    count_query = f"SELECT COUNT(*) FROM {database}.{table_name}"
                    record_count = clickhouse_client.command(count_query)
                    if isinstance(record_count, str):
                        record_count = int(record_count)
                except:
                    record_count = 0
                
                # Удаляем все данные
                # В ClickHouse для удаления всех данных используем TRUNCATE или ALTER TABLE DELETE
                try:
                    # Пробуем TRUNCATE (если поддерживается)
                    truncate_query = f"TRUNCATE TABLE {database}.{table_name}"
                    clickhouse_client.command(truncate_query)
                except:
                    # Если TRUNCATE не поддерживается, используем ALTER TABLE DELETE
                    delete_query = f"ALTER TABLE {database}.{table_name} DELETE WHERE 1=1"
                    clickhouse_client.command(delete_query)
                    
                    # Оптимизируем таблицу для применения изменений
                    try:
                        optimize_query = f"OPTIMIZE TABLE {database}.{table_name} FINAL"
                        clickhouse_client.command(optimize_query)
                    except:
                        pass  # Игнорируем ошибки оптимизации
                
                logger.info(f"✅ Очищена таблица {database}.{table_name}: удалено {record_count} записей")
                cleared_tables.append((f"{database}.{table_name}", record_count))
            else:
                logger.info(f"⏭️  Таблица {database}.{table_name} не существует, пропускаем")
                
        except Exception as e:
            logger.warning(f"⚠️  Ошибка при очистке таблицы {database}.{table_name}: {e}")
            # Продолжаем очистку других таблиц
    
    # Итоговая статистика
    logger.info("=" * 60)
    logger.info("ИТОГИ ОЧИСТКИ CLICKHOUSE")
    logger.info("=" * 60)
    if cleared_tables:
        total_records = sum(count for _, count in cleared_tables)
        logger.info(f"Всего очищено таблиц: {len(cleared_tables)}")
        logger.info(f"Всего удалено записей: {total_records}")
        for table_name, count in cleared_tables:
            logger.info(f"  - {table_name}: {count} записей")
    else:
        logger.info("Не было найдено таблиц для очистки")
    logger.info("=" * 60)
    
    return {
        "status": "success",
        "cleared_tables": len(cleared_tables),
        "total_records": sum(count for _, count in cleared_tables) if cleared_tables else 0
    }


@task(dag=dag)
def show_cleanup_summary(postgres_result, clickhouse_result):
    """
    Показывает итоговую сводку по очистке
    """
    logger = LoggingMixin().log
    
    logger.info("=" * 60)
    logger.info("ИТОГОВАЯ СВОДКА ОЧИСТКИ ДАННЫХ")
    logger.info("=" * 60)
    
    pg_tables = postgres_result.get("cleared_tables", 0)
    pg_records = postgres_result.get("total_records", 0)
    ch_tables = clickhouse_result.get("cleared_tables", 0)
    ch_records = clickhouse_result.get("total_records", 0)
    
    logger.info(f"PostgreSQL:")
    logger.info(f"  - Очищено таблиц: {pg_tables}")
    logger.info(f"  - Удалено записей: {pg_records}")
    
    logger.info(f"ClickHouse:")
    logger.info(f"  - Очищено таблиц: {ch_tables}")
    logger.info(f"  - Удалено записей: {ch_records}")
    
    logger.info(f"ВСЕГО:")
    logger.info(f"  - Очищено таблиц: {pg_tables + ch_tables}")
    logger.info(f"  - Удалено записей: {pg_records + ch_records}")
    
    logger.info("=" * 60)
    logger.info("✅ Очистка всех данных завершена успешно!")
    logger.info("=" * 60)


# Определяем зависимости задач
pg_result = clear_postgres_tables()
ch_result = clear_clickhouse_tables()
summary = show_cleanup_summary(pg_result, ch_result)
