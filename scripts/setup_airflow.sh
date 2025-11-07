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

# Скрипт для настройки Airflow подключений

echo "Настройка подключений Airflow..."

# Ожидаем пока Airflow будет готов
echo "Ожидание готовности Airflow..."
sleep 30

# Создаем администратора (если еще не создан)
echo "Создание администратора Airflow..."
$DOCKER_COMPOSE exec -T airflow-webserver airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password admin 2>/dev/null || echo "Пользователь admin уже существует"

# Создаем подключение к PostgreSQL через переменные окружения
echo "Настройка подключения к PostgreSQL..."

# Создаем connection через airflow CLI
$DOCKER_COMPOSE exec -T airflow-scheduler airflow connections add \
  postgres_sber_data \
  --conn-type postgres \
  --conn-host postgres \
  --conn-schema sber_data \
  --conn-login airflow \
  --conn-password airflow \
  --conn-port 5432 2>/dev/null || echo "Подключение postgres_sber_data уже существует"

echo "Настройка завершена!"
echo "Airflow UI доступен по адресу: http://localhost:8080"
echo "Используйте admin/admin для входа"

