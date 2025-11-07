# MOEX Pipeline

Автоматический ETL-пайплайн для ежедневного сбора, обработки и визуализации данных по акциям с Московской биржи (SBER, GAZP, YNDX).

## 🚀 Быстрый старт

### Требования

- **Docker Desktop** (для macOS M1/M2 рекомендуется версия с поддержкой Rosetta)
- **Git**
- **~10 GB** свободного места на диске

### Установка и запуск

```bash
# 1. Клонируйте репозиторий (замените <your-repo-url> на URL вашего репозитория)
git clone <your-repo-url>
cd moex-pipeline

# 2. Запустите все сервисы
./scripts/start.sh

# Или вручную:
docker compose up -d
```

**Время первого запуска:** ~3-5 минут (скачивание образов и инициализация)

### Веб-интерфейсы

После запуска доступны:

- **Airflow**: http://localhost:8080
  - Логин: `admin`
  - Пароль: `admin`

- **Superset**: http://localhost:8088
  - Логин: `admin`
  - Пароль: `admin`

## 📋 Первоначальная настройка

### 1. Проверка статуса

```bash
./scripts/check_status.sh
```

### 2. Настройка Airflow (создание таблиц и подключений)

Таблицы создаются автоматически при первом запуске через init скрипты.

**Подключение PostgreSQL создается автоматически при инициализации Airflow.**

**Проверка подключения PostgreSQL в Airflow (опционально):**

1. Откройте http://localhost:8080
2. Перейдите в **Admin > Connections**
3. Проверьте соединение `postgres_sber_data`:
   - **Conn Type**: Postgres
   - **Host**: `postgres`
   - **Schema**: `sber_data`
   - **Login**: `airflow`
   - **Password**: `airflow`
   - **Port**: `5432`

**Если подключение отсутствует**, создайте его вручную или запустите:
```bash
./scripts/setup_airflow.sh
```

### 3. Подключение к ClickHouse в DBeaver

**Важно:** Для работы с ClickHouse в DBeaver необходимо установить правильный драйвер.

**Шаги подключения:**

1. **Установите драйвер ClickHouse в DBeaver:**

   **Вариант A: Использовать встроенный драйвер (DBeaver 23.1.0+)**
   - В DBeaver уже есть встроенная поддержка ClickHouse
   - Просто выберите **ClickHouse** при создании нового подключения

   **Вариант B: Установить драйвер вручную (если встроенного нет)**
   - Откройте DBeaver
   - Перейдите в **Database > Driver Manager**
   - Нажмите **New Driver**
   - Настройки:
     - **Driver Name**: `ClickHouse`
     - **Driver Type**: `ClickHouse`
     - **Class Name**: `com.clickhouse.jdbc.ClickHouseDriver` (новый драйвер) или `ru.yandex.clickhouse.ClickHouseDriver` (старый)
     - **URL Template**: `jdbc:clickhouse://{host}:{port}/{database}`
     - **Default Port**: `8123`
   - **Libraries (JAR файлы):**
     - JAR файлы — это Java библиотеки, которые нужны драйверу для работы
     - Скачайте их с Maven Central и добавьте в настройки драйвера (вкладка "Libraries"):
       - **Shaded версия (РЕКОМЕНДУЕТСЯ - проще всего):**
         - [clickhouse-jdbc-0.7.1-patch1-shaded.jar](https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.7.1-patch1/clickhouse-jdbc-0.7.1-patch1-shaded.jar)
         - ⚡ **Преимущество:** Все зависимости уже включены, нужен только один файл!
         - **Class Name**: `com.clickhouse.jdbc.ClickHouseDriver`
       - **Обычная версия (если shaded не работает):**
         - [clickhouse-jdbc-0.6.0.jar](https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.6.0/clickhouse-jdbc-0.6.0.jar) или [0.7.0.jar](https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.7.0/clickhouse-jdbc-0.7.0.jar)
         - [clickhouse-http-client-0.6.0.jar](https://repo1.maven.org/maven2/com/clickhouse/clickhouse-http-client/0.6.0/clickhouse-http-client-0.6.0.jar)
         - [slf4j-api-1.7.36.jar](https://repo1.maven.org/maven2/org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar)
       - **Старый драйвер (если новый не работает):**
         - [clickhouse-jdbc-0.3.2.jar](https://repo1.maven.org/maven2/ru/yandex/clickhouse/clickhouse-jdbc/0.3.2/clickhouse-jdbc-0.3.2.jar)
     - **Как добавить JAR файлы:**
       1. В настройках драйвера перейдите на вкладку "Libraries"
       2. Нажмите "Add File"
       3. Выберите скачанный JAR файл (для shaded версии нужен только один файл!)

2. **Создайте новое подключение:**
   - **Database > New Database Connection**
   - Выберите **ClickHouse**
   - Настройки подключения:
     - **Host**: `localhost`
     - **Port**: `8123` (HTTP интерфейс - рекомендуется) или `9000` (Native протокол)
     - **Database**: `sber_analytics`
     - **User**: `default`
     - **Password**: `s3berCH!2025`
   - **Дополнительные настройки (вкладка "Driver properties"):**
     - Убедитесь, что следующие свойства установлены правильно:
       - `use_time_zone` = `false` ✅
       - `use_server_time_zone` = `false` ⚠️ (важно! может вызывать ошибки)
       - `server_time_zone` = оставьте пустым или установите `UTC`
       - `compress` = `false` ⚠️ (отключите сжатие - может вызывать ошибки LZ4 decompression)
       - `decompress` = `false` (отключите декомпрессию)
       - `http_use_basic_auth` = `true` ✅
       - `format` = `RowBinaryWithNamesAndTypes` (можно оставить)

3. **Если подключение не работает, попробуйте:**
   
   **Через Generic JDBC:**
   - **Database > New Database Connection > Generic JDBC**
   - **JDBC URL**: `jdbc:clickhouse://localhost:8123/sber_analytics`
   - **Driver Class**: `com.clickhouse.jdbc.ClickHouseDriver` или `ru.yandex.clickhouse.ClickHouseDriver`
   - **User**: `default`
   - **Password**: `s3berCH!2025`

   **Или через HTTP напрямую:**
   - Используйте **REST API** подключение или **HTTP** драйвер
   - **URL**: `http://localhost:8123`
   - **Database**: `sber_analytics`
   - **User**: `default`
   - **Password**: `s3berCH!2025`

**Проверка подключения:**
```sql
SELECT COUNT(*) FROM sber_analytics.moex_transformed_data;
SELECT version();
```

**Устранение проблем:**
- Если ошибка "Execution failed", проверьте версию драйвера (используйте 0.6.x или 0.7.x)
- Убедитесь, что порты 8123 и 9000 не заблокированы брандмауэром
- Попробуйте использовать порт 8123 вместо 9000
- Обновите DBeaver до версии 23.1.0 или новее

### 4. Запуск DAG

1. В Airflow UI найдите DAG `moex_daily_pipeline`
2. Включите DAG (переключатель справа)
3. Для немедленного запуска нажмите **Trigger DAG**

**При первом запуске** DAG загрузит исторические данные за последние 10 лет (~10-15 минут).

## 🔐 Учетные данные

### Базы данных

- **PostgreSQL**:
  - Пользователь: `airflow`
  - Пароль: `airflow`
  - База данных: `sber_data` (для данных), `airflow` (для Airflow)

- **ClickHouse**:
  - Пользователь: `default`
  - Пароль: `s3berCH!2025`
  - База данных: `sber_analytics`
  - HTTP порт: `8123`
  - Native порт: `9000`

### Веб-интерфейсы

- **Airflow**: `admin` / `admin`
- **Superset**: `admin` / `admin`

⚠️ **Важно для production:** Измените все пароли в `docker-compose.yml` и `config/clickhouse_users.xml`!

## 📊 Что делает пайплайн

1. **Извлекает данные** с MOEX ISS API (дневные бары для SBER, GAZP, YNDX)
2. **Валидирует** данные (проверка корректности OHLC, дат, объемов)
3. **Сохраняет** сырые данные в PostgreSQL
4. **Рассчитывает метрики**:
   - Скользящее среднее за 7 дней (MA 7)
   - Дневная доходность (%)
   - Изменение цены за день
5. **Загружает** преобразованные данные в ClickHouse для аналитики
6. **Визуализирует** данные в Superset

## 🗂️ Структура проекта

```
moex-pipeline/
├── docker-compose.yml          # Конфигурация всех сервисов
├── Dockerfile.superset         # Кастомный образ Superset
├── requirements.txt            # Python зависимости
│
├── dags/                       # Airflow DAG'и
│   ├── moex_daily_pipeline.py # Основной ETL пайплайн
│   └── clear_all_data.py       # DAG для очистки данных
│
├── init/                       # Скрипты инициализации БД
│   ├── postgres_init.sh        # Скрипт создания БД PostgreSQL
│   ├── postgres_moex_pipeline.sql  # Схема таблиц PostgreSQL
│   └── clickhouse_moex_pipeline.sql # Схема таблиц ClickHouse
│
├── config/                     # Конфигурационные файлы
│   ├── clickhouse_users.xml    # Настройки ClickHouse
│   └── dashboard.css           # Стили для Superset дашбордов
│
├── scripts/                    # Скрипты автоматизации
│   ├── start.sh                # Запуск всех сервисов
│   ├── setup_airflow.sh        # Настройка Airflow
│   └── check_status.sh         # Проверка статуса
│
└── docs/                       # Документация
    ├── ARCHITECTURE.md         # Описание архитектуры
    └── DASHBOARD_EXAMPLES.md   # Примеры графиков для дашборда
```

## 🔧 Основные команды

```bash
# Запуск всех сервисов
./scripts/start.sh
# или
docker compose up -d

# Остановка
docker compose down

# Просмотр логов
docker compose logs -f [service_name]
# Например:
docker compose logs -f airflow-scheduler
docker compose logs -f superset

# Проверка статуса
./scripts/check_status.sh

# Перезапуск сервиса
docker compose restart [service_name]

# Полная очистка (удаление данных)
docker compose down -v
```

## 📈 Расписание

- **Автоматический запуск**: Ежедневно в 02:00 (UTC)
- **Ручной запуск**: Доступен в любое время через Airflow UI

## 🐛 Troubleshooting

### Проблема: Docker не запускается на macOS M1/M2

**Решение**: Убедитесь, что Docker Desktop использует Rosetta 2 для эмуляции x86_64. В `docker-compose.yml` уже указано `platform: linux/amd64`.

### Проблема: DAG не загружается

**Решение**: 
```bash
# Проверьте логи
docker compose logs airflow-scheduler

# Перезапустите scheduler
docker compose restart airflow-scheduler
```

### Проблема: ClickHouse не подключается

**Решение**: Проверьте пароль в `config/clickhouse_users.xml` и убедитесь, что контейнер запущен:
```bash
docker compose ps clickhouse
docker compose logs clickhouse
```

### Проблема: Порты заняты

**Решение**: Измените порты в `docker-compose.yml`:
- Airflow: `8080:8080` → `8081:8080`
- Superset: `8088:8088` → `8089:8088`

## 📚 Дополнительная информация

- **Архитектура проекта**: см. `docs/ARCHITECTURE.md`
- **Примеры графиков для дашборда**: см. `docs/DASHBOARD_EXAMPLES.md`

## 🔄 Обновление проекта

```bash
# Остановите контейнеры
docker compose down

# Обновите код
git pull

# Пересоберите образы (если нужно)
docker compose build

# Запустите снова
docker compose up -d
```

## 📝 Лицензия

MIT

