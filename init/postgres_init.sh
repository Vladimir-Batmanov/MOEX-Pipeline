#!/bin/bash
set -e

# Создание базы данных sber_data
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE DATABASE sber_data;
EOSQL

# Выполнение SQL скрипта для создания таблиц
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname sber_data -f /docker-entrypoint-initdb.d/postgres_init.sql

