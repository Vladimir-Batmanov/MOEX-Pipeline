#!/bin/bash

# Получаем путь к корню проекта
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

# Определение команды Docker Compose
if command -v docker-compose &> /dev/null; then
    DOCKER_COMPOSE="docker-compose"
elif docker compose version &> /dev/null; then
    DOCKER_COMPOSE="docker compose"
else
    echo "❌ Docker Compose не найден."
    exit 1
fi

echo "=== Проверка статуса сервисов MOEX Pipeline ==="
echo ""

# Проверка Docker контейнеров
echo "📦 Docker контейнеры:"
$DOCKER_COMPOSE ps
echo ""

# Проверка PostgreSQL
echo "🐘 PostgreSQL:"
if $DOCKER_COMPOSE exec -T postgres pg_isready -U airflow > /dev/null 2>&1; then
    echo "  ✓ PostgreSQL доступен"
    echo "  📊 Базы данных:"
    $DOCKER_COMPOSE exec -T postgres psql -U airflow -d airflow -c "\l" 2>/dev/null | grep -E "Name|sber_data|airflow" || echo "  Не удалось получить список БД"
else
    echo "  ✗ PostgreSQL недоступен"
fi
echo ""

# Проверка ClickHouse
echo "🏦 ClickHouse:"
if curl -s http://localhost:8123/ping > /dev/null 2>&1; then
    echo "  ✓ ClickHouse доступен"
    echo "  📊 Базы данных:"
    $DOCKER_COMPOSE exec -T clickhouse clickhouse-client --query "SHOW DATABASES" 2>/dev/null || echo "  Не удалось получить список БД"
else
    echo "  ✗ ClickHouse недоступен"
fi
echo ""

# Проверка Airflow
echo "🛫 Airflow:"
if curl -s http://localhost:8080/health > /dev/null 2>&1; then
    echo "  ✓ Airflow Webserver доступен"
    echo "  🌐 UI: http://localhost:8080"
else
    echo "  ✗ Airflow Webserver недоступен"
fi

if $DOCKER_COMPOSE ps | grep -q "airflow-scheduler.*Up"; then
    echo "  ✓ Airflow Scheduler работает"
    
    # Проверка DAG'ов
    echo "  📋 Активные DAG'и:"
    $DOCKER_COMPOSE exec -T airflow-scheduler airflow dags list 2>/dev/null | grep "sber_moex_data_pipeline" || echo "    DAG не найден"
else
    echo "  ✗ Airflow Scheduler не работает"
fi
echo ""

# Проверка Superset
echo "📊 Superset:"
if curl -s http://localhost:8088/health > /dev/null 2>&1; then
    echo "  ✓ Superset доступен"
    echo "  🌐 UI: http://localhost:8088"
else
    echo "  ✗ Superset недоступен"
fi
echo ""

# Общая информация
echo "📈 Полезные команды:"
echo "  Просмотр логов:     $DOCKER_COMPOSE logs -f [service_name]"
echo "  Перезапуск:         $DOCKER_COMPOSE restart [service_name]"
echo "  Остановка:          $DOCKER_COMPOSE down"
echo "  Полная очистка:     $DOCKER_COMPOSE down -v"
echo ""

echo "=== Проверка завершена ==="

