# api_minio_postgres_clickhause_superset

# Crypto Market ELT Pipeline & Analytics DWH

Сквозной ELT-пайплайн для ежедневного сбора, хранения и аналитической обработки данных криптовалютного рынка с визуализацией в BI. Проект реализует многослойную архитектуру данных (Data Lake → Stage/ODS → Analytical Data Mart) с полной идемпотентностью всех этапов.

## Архитектура пайплайна

```text
[ Massive REST API ]
         │
         ▼  (Apache Airflow: Extract + Rate Limit Control)
[ MinIO (S3 Data Lake) ]  ──► Raw Layer: партиционированные JSON-срезы (raw/massive_api/.../{ds}/)
         │
         ▼  (Python CSV Stream + Postgres COPY + Upsert)
[ PostgreSQL (DWH) ]      ──► Stage & ODS Layer: нормализованные справочники и факты (stage.*, ods.*)
         │
         ▼  (ClickHouse postgresql() engine + QUALIFY)
[ ClickHouse (OLAP) ]     ──► Data Mart Layer: витрины с оконными функциями (dm_crypto_daily, dm_crypto_analytics)
         │
         ▼  (clickhouse-connect)
[ Apache Superset ]       ──► BI Layer: интерактивный дашборд рыночной аналитики
```

## Стек технологий

- **Оркестрация:** Apache Airflow 2.x (PythonOperator, S3Hook, PostgresHook, BaseHook)
- **Data Lake (S3):** MinIO
- **Транзакционное хранилище (ODS):** PostgreSQL 13
- **Аналитическое хранилище (OLAP):** ClickHouse 24.8
- **Визуализация (BI):** Apache Superset 4.0
- **Инфраструктура:** Docker, Docker Compose

---

## Ключевые инженерные решения

1. **Разделение потоков (Dimensions & Facts):**
   - `massive_tickers_elt` — ежедневное обновление справочника торговых инструментов (`ods.tickers`).
   - `massive_daily_bars_elt` — сбор агрегированных дневных свечей (OHLCV, VWAP, количество сделок) по всем активным крипто-парам (`ods.daily_bars`).
2. **Идемпотентность на каждом слое:**
   - **S3 (MinIO):** перезапись партиций по логической дате запуска (`replace=True`).
   - **PostgreSQL:** загрузка в буферные таблицы `stage.*` через высокопроизводительный протокол `COPY FROM STDIN` с последующим атомарным `INSERT ... ON CONFLICT DO UPDATE` в слой `ods.*`.
   - **ClickHouse:** использование движка `ReplacingMergeTree(loaded_at)` с ключом сортировки `(ticker, trade_date)` для автоматической дедупликации при перезапусках (Backfill).
3. **Оптимизация нагрузки и работа с ограничениями API:**
   - **Airflow как дирижер, а не грузчик:** перелив данных из PostgreSQL в ClickHouse выполняется напрямую силами движка ClickHouse через табличную функцию `postgresql(...)` без загрузки данных в оперативную память воркеров Airflow.
   - **Rate Limit & Backfill:** реализован контроль лимитов бесплатного тарифа API (5 RPM) через последовательное выполнение (`max_active_runs=1`), паузы и автоматические ретраи.
   - **Защита оконных функций от Predicate Pushdown:** при расчете скользящего среднего за 7 дней (`ma_7d_close`) и накопительного оборота с начала месяца (`mtd_turnover_usd`) используется фильтрация через `QUALIFY`, исключающая преждевременное отсечение исторического окна оптимизатором запросов.

---

## Визуализация (Apache Superset)

На базе витрины `dwh.dm_crypto_analytics` собран интерактивный дашборд **Crypto Dashboard**, включающий:

- **KPI-метрики с трендом:** суммарный денежный оборот в USD (`turnover_usd`) и общее количество транзакций за период.
- **Динамика цен и трендов:** сравнение цены закрытия (`close_price`) и 7-дневного скользящего среднего (`ma_7d_close`).
- **Рейтинг ликвидности:** Топ-10 активов по долларовому обороту.
- **Анализ волатильности:** сводная таблица дневной доходности и внутридневных колебаний.
- **Матрица «Риск vs Ликвидность»:** пузырьковая диаграмма зависимости волатильности от оборота и числа сделок.

![Crypto Dashboard](./img/superset.png)

![Crypto Dashboard](./img/crypto-dashboard.jpg)

---

## Структура репозитория

```text
├── dags/
│   ├── massive_tickers_elt.py      # DAG загрузки справочника инструментов
│   └── massive_daily_bars_elt.py   # DAG загрузки свечей и расчета витрин ClickHouse
├── sql/
│   ├── postgres_ddl.sql            # DDL схем stage и ods в PostgreSQL
│   └── clickhouse_ddl.sql          # DDL витрин ReplacingMergeTree в ClickHouse
├── docs/
│   └── img/superset.png       # Скриншот дашборда Superset
├── docker-compose.yml              # Конфигурация сервисов (Airflow, MinIO, Postgres, ClickHouse, Superset)
├── .env.example                    # Шаблон переменных окружения
└── README.md
```

---

## Быстрый старт

1. **Клонируйте репозиторий и создайте файл `.env`:**

   ```bash
   git clone git@github.com:bulat-nitaliev/api_minio_postgres_clickhause_superset.git
   cd api_minio_postgres_clickhause_superset
   cp .env.example .env
   ```

   Заполните в `.env` ваш API-ключ Massive и креды для баз данных.

2. **Запустите инфраструктуру:**

   ```bash
   docker compose up -d
   ```

3. **Инициализируйте таблицы в БД:**

   - Выполните `sql/psql.sql` в PostgreSQL (порт `5431`).
   - Выполните `sql/clickhouse.sql` в ClickHouse (порт `8123`).

4. **Настройте подключения в Airflow UI (`http://localhost:8080`):**

   - Создайте Connections: `massive_id` (HTTP), `minio_id` (AWS/S3), `postgres_dwh` (Postgres), `clickhouse_http` (HTTP).
   - Задайте Variables: `bucket_name`, `tickers`, `massive_api_config`.
   - Активируйте DAG-и `massive_tickers_elt` и `massive_daily_bars_elt`.

5. **Откройте дашборд в Superset (`http://localhost:8088`):**
   - Подключите ClickHouse
   - Постройте дашборд

## 📊 Дашборд в Apache Superset

Для визуализации витрины данных настроен интерактивный дашборд, отвечающий на ключевые бизнес-вопросы по анализу крипторынка:

|   №   | Тип графика в Superset                                            | Что настроить (X / Y / Metrics)                                                                                                                                           | На какой бизнес-вопрос отвечает                                                                                              |
| :---: | :---------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :--------------------------------------------------------------------------------------------------------------------------- |
| **1** | **Big Number with Trendline**<br>_(2 карточки сверху)_            | • **Карточка 1:** `SUM(turnover_usd)` по дате `trade_date`<br>• **Карточка 2:** `SUM(transactions_count)` по дате `trade_date`                                            | Показывает общий пульс рынка: суммарный оборот в USD и количество сделок за период с мини-трендом по дням.                   |
| **2** | **Time-series Line Chart**<br>_(Динамика цены и тренд)_           | • **Time Column:** `trade_date`<br>• **Metrics:** `AVG(close_price)`, `AVG(ma_7d_close)`<br>• **Dimensions:** `ticker` _(фильтр на 1 крупный тикер, например `X:BTCUSD`)_ | Позволяет сравнивать фактическую цену закрытия со сглаженным 7-дневным трендом (`MA-7`) и видеть точки пробоя или разворота. |
| **3** | **Bar Chart**<br>_(Топ-10 по обороту)_                            | • **X-Axis:** `currency_name`<br>• **Metric:** `SUM(turnover_usd)`<br>• **Row Limit:** `10`, сортировка по убыванию                                                       | Выявляет самые ликвидные активы (где крутятся основные деньги).                                                              |
| **4** | **Table**<br>_(Лидеры роста и волатильности)_                     | • **Dimensions:** `ticker`, `currency_name`<br>• **Metrics:** `AVG(daily_return_pct)`, `AVG(volatility_pct)`, `SUM(turnover_usd)`                                         | Сводная таблица для поиска самых «прыгающих» (волатильных) монет с условным форматированием цвета (зеленый/красный).         |
| **5** | **Scatter Plot**<br>_(Риск vs Ликвидность)_                       | • **Entity:** `ticker`<br>• **X-Axis:** `SUM(turnover_usd)` _(лог. шкала)_<br>• **Y-Axis:** `AVG(volatility_pct)`<br>• **Bubble Size:** `SUM(transactions_count)`         | Показывает аномалии: низколиквидные токены с бешеной волатильностью против стабильных гигантов.                              |
| **6** | **Time-series Area / Line Chart**<br>_(Накопительный оборот MTD)_ | • **Time Column:** `trade_date`<br>• **Metric:** `SUM(mtd_turnover_usd)`<br>• **Dimensions:** `ticker` _(фильтр на выбранные активы)_                                     | Отображает растущую кривую оборота с начала месяца (`Month-to-Date`) и помогает оценить темпы накопления ликвидности.        |
