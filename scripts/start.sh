#!/bin/bash

echo "🚀 Запуск MOEX Pipeline проекта..."
echo ""

# Проверка Docker
if ! command -v docker &> /dev/null; then
    echo "❌ Docker не установлен. Пожалуйста, установите Docker Desktop."
    exit 1
fi

# Проверка Docker Compose (новая или старая версия)
if command -v docker-compose &> /dev/null; then
    DOCKER_COMPOSE="docker-compose"
elif docker compose version &> /dev/null; then
    DOCKER_COMPOSE="docker compose"
else
    echo "❌ Docker Compose не найден."
    exit 1
fi

echo "✓ Docker и Docker Compose установлены (используется: $DOCKER_COMPOSE)"
echo ""

# Проверка запущенного Docker
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker не запущен. Запустите Docker Desktop."
    exit 1
fi

echo "✓ Docker запущен"
echo ""

# Остановка старых контейнеров
echo "🛑 Останавливаем старые контейнеры (если есть)..."
$DOCKER_COMPOSE down 2>/dev/null
echo ""

# Очистка volumes (опционально, закомментировано)
# echo "🗑️  Удаление старых данных..."
# $DOCKER_COMPOSE down -v
# echo ""

# Получаем путь к корню проекта
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

# Создание необходимых директорий
echo "📁 Создание необходимых директорий..."
mkdir -p logs plugins config
chmod +x init/*.sh 2>/dev/null
chmod +x scripts/*.sh 2>/dev/null
echo ""

# Запуск контейнеров
echo "🚀 Запуск всех сервисов..."
$DOCKER_COMPOSE up -d

echo ""
echo "⏳ Ожидание инициализации сервисов (это может занять 2-3 минуты)..."
sleep 30

echo ""
echo "🔍 Проверка статуса..."
$DOCKER_COMPOSE ps

# Получаем путь к корню проекта
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

echo ""
echo "📊 Запуск скрипта проверки статуса..."
./scripts/check_status.sh

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "✅ Все сервисы запущены!"
echo ""
echo "🌐 Веб-интерфейсы:"
echo "   Airflow:  http://localhost:8080"
echo "             Логин: admin, Пароль: admin"
echo ""
echo "   Superset: http://localhost:8088"
echo "             Логин: admin, Пароль: admin"
echo ""
echo "📋 Следующие шаги:"
echo "   1. Настройте Airflow: ./scripts/setup_airflow.sh"
echo "   2. Проверьте статус: ./scripts/check_status.sh"
echo "   3. Откройте Airflow UI и включите DAG"
echo "   4. Следуйте инструкциям в README.md"
echo ""
echo "📚 Документация:"
echo "   - README.md: Основная документация"
echo "   - docs/ARCHITECTURE.md: Архитектура системы"
echo "   - docs/DASHBOARD_EXAMPLES.md: Примеры графиков для дашборда"
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

