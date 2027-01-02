from datetime import datetime, timedelta, timezone
import csv
import io
import json
import logging
import requests
import time

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook


def extract_bars_to_minio(**context):
    config = Variable.get('massive_api_config', deserialize_json=True) 
    bucket_name = config.get("bucket_name")
    conn = BaseHook.get_connection("massive_id")
    base_url = conn.host.rstrip("/")

    # ds — дата закрытого торгового дня (YYYY-MM-DD)
    trade_date = context["ds"]
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # Перенесли защиту в первую таску: при ручном запуске за сегодня пропускаем запрос к API
    if trade_date >= today_utc:
        logging.warning(f"Дата {trade_date} еще не закрыта (сегодня {today_utc}). Пропускаем запрос.")
        return
    url = f"{base_url}/v2/aggs/grouped/locale/global/market/crypto/{trade_date}"
    params = {
        "adjusted": "true",
        "apiKey": conn.password,
    }
    

    logging.info(f"Запрашиваем свечи за {trade_date}: {url}")
    response = requests.get(url, params=params, timeout=20)
    # Пауза 13 сек для соблюдения лимита Free Tier (5 запросов в минуту)
    if not response.ok:
        logging.error("API Error Details: %s", response.text)

    response.raise_for_status()
    time.sleep(20)


    data = response.json()
    results = data.get("results", [])
    logging.info(f"Получено свечей за {trade_date}: {len(results)}")

    if not results:
        logging.warning(f"За {trade_date} API вернул 0 записей. Сохранение в MinIO пропущено.")
        return

    s3_key = f"raw/massive_api/daily_bars/{trade_date}/data.json"
    s3_hook = S3Hook(aws_conn_id="minio_id")

    s3_hook.load_string(
        string_data=json.dumps(results, ensure_ascii=False),
        key=s3_key,
        bucket_name=bucket_name,
        replace=True,
    )
    logging.info(f"Свечи сохранены в s3://{bucket_name}/{s3_key}")


def load_bars_minio_to_postgres(**context):
    config = Variable.get('massive_api_config', deserialize_json=True) 
    bucket_name = config.get("bucket_name")
    trade_date = context["ds"]
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # 1. Защита от ручного запуска за текущий незакрытый день (чтобы не ловить 403)
    if trade_date >= today_utc:
        logging.warning(f"Дата {trade_date} еще не закрыта (сегодня {today_utc}). Пропускаем запрос.")
        return
    
    s3_key = f"raw/massive_api/daily_bars/{trade_date}/data.json"

    s3_hook = S3Hook(aws_conn_id="minio_id")
    if not s3_hook.check_for_key(key=s3_key, bucket_name=bucket_name):
        logging.warning(f"Файл {s3_key} не найден в MinIO. Загрузка в Postgres пропущена.")
        return

    records = json.loads(s3_hook.read_key(key=s3_key, bucket_name=bucket_name))
    if not records:
        return

    columns = [
        "ticker", "trade_date", "open_price", "high_price",
        "low_price", "close_price", "volume", "vwap", "transactions_count"
    ]
    csv_buffer = io.StringIO()
    writer = csv.writer(csv_buffer, delimiter="\t", quoting=csv.QUOTE_MINIMAL)

    for row in records:
        # Переводим timestamp в мс в дату UTC (на случай если в батче будут разные даты)
        ts_ms = row.get("t")
        row_date = (
            datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
            if ts_ms else trade_date
        )

        writer.writerow([
            row.get("T"),
            row_date,
            row.get("o"),
            row.get("h"),
            row.get("l"),
            row.get("c"),
            row.get("v"),
            row.get("vw"),
            row.get("n"),
        ])
    csv_buffer.seek(0)

    pg_hook = PostgresHook(postgres_conn_id="postgres_dwh")
    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE stage.daily_bars;")
            cur.copy_expert(
                f"COPY stage.daily_bars ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv, DELIMITER E'\\t', NULL '')",
                csv_buffer
            )

            upsert_sql = """
                INSERT INTO ods.daily_bars (
                    ticker, trade_date, open_price, high_price,
                    low_price, close_price, volume, vwap, transactions_count, loaded_at
                )
                SELECT DISTINCT ON (ticker, trade_date)
                    ticker, trade_date, open_price, high_price,
                    low_price, close_price, volume, vwap, transactions_count, CURRENT_TIMESTAMP
                FROM stage.daily_bars
                WHERE ticker IS NOT NULL AND trade_date IS NOT NULL
                ON CONFLICT (ticker, trade_date) DO UPDATE SET
                    open_price = EXCLUDED.open_price,
                    high_price = EXCLUDED.high_price,
                    low_price = EXCLUDED.low_price,
                    close_price = EXCLUDED.close_price,
                    volume = EXCLUDED.volume,
                    vwap = EXCLUDED.vwap,
                    transactions_count = EXCLUDED.transactions_count,
                    loaded_at = CURRENT_TIMESTAMP;
            """
            cur.execute(upsert_sql)
        conn.commit()
        logging.info(f"Загружено/обновлено {len(records)} записей в ods.daily_bars за {trade_date}")
    except Exception as e:
        conn.rollback()
        logging.error(f"Ошибка при загрузке свечей в Postgres: {e}")
        raise
    finally:
        conn.close()


def load_postgres_to_clickhouse(**context):
    trade_date = context["ds"]
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if trade_date >= today_utc:
        return

    # Берем креды Postgres и ClickHouse из Airflow Connections
    pg_conn = BaseHook.get_connection("postgres_dwh")
    ch_conn = BaseHook.get_connection("clickhouse_http")

    # SQL-запрос, который выполняется на стороне ClickHouse:
    # ClickHouse сам читает данные из Postgres, джойнит справочник и считает бизнес-метрики
    query = f"""
    INSERT INTO dwh.dm_crypto_daily (
        ticker, currency_name, base_currency_symbol, base_currency_name,
        trade_date, open_price, high_price, low_price, close_price,
        volume, vwap, transactions_count, daily_return_pct, volatility_pct, loaded_at
    )
    SELECT
        b.ticker,
        coalesce(t.name, b.ticker) AS currency_name,
        coalesce(t.base_currency_symbol, '') AS base_currency_symbol,
        coalesce(t.base_currency_name, '') AS base_currency_name,
        b.trade_date,
        b.open_price,
        b.high_price,
        b.low_price,
        b.close_price,
        b.volume,
        b.vwap,
        coalesce(b.transactions_count, 0) AS transactions_count,
        if(b.open_price > 0, round(((b.close_price - b.open_price) / b.open_price) * 100, 2), 0) AS daily_return_pct,
        if(b.open_price > 0, round(((b.high_price - b.low_price) / b.open_price) * 100, 2), 0) AS volatility_pct,
        now() AS loaded_at
    FROM postgresql(
        '{pg_conn.host}:{pg_conn.port or 5432}',
        '{pg_conn.schema}',
        'daily_bars',
        '{pg_conn.login}',
        '{pg_conn.password}',
        'ods'
    ) AS b
    LEFT JOIN postgresql(
        '{pg_conn.host}:{pg_conn.port or 5432}',
        '{pg_conn.schema}',
        'tickers',
        '{pg_conn.login}',
        '{pg_conn.password}',
        'ods'
    ) AS t ON b.ticker = t.ticker
    WHERE b.trade_date = '{trade_date}';
    """

    ch_url = f"{ch_conn.host.rstrip('/')}:{ch_conn.port or 8123}/"
    response = requests.post(
        ch_url,
        params={"database": "dwh"},
        data=query.encode("utf-8"),
        auth=(ch_conn.login, ch_conn.password),
        timeout=30,
    )
    response.raise_for_status()
    logging.info(f"Витрина dwh.dm_crypto_daily успешно обновлена за {trade_date}")



def build_clickhouse_analytics_mart(**context):
    trade_date = context["ds"]
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if trade_date >= today_utc:
        return

    ch_conn = BaseHook.get_connection("clickhouse_http")

    query = f"""
    INSERT INTO dwh.dm_crypto_analytics (
        ticker, currency_name, base_currency_symbol, trade_date,
        close_price, turnover_usd, transactions_count,
        daily_return_pct, volatility_pct,
        ma_7d_close, mtd_turnover_usd, prev_day_close, loaded_at
    )
    SELECT
        ticker,
        currency_name,
        base_currency_symbol,
        trade_date,
        close_price,
        turnover_usd,
        transactions_count,
        daily_return_pct,
        volatility_pct,
        round(avg(close_price) OVER (
            PARTITION BY ticker ORDER BY trade_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 6) AS ma_7d_close,
        round(sum(turnover_usd) OVER (
            PARTITION BY ticker, toYYYYMM(trade_date) ORDER BY trade_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ), 2) AS mtd_turnover_usd,
        lagInFrame(close_price, 1, close_price) OVER (
            PARTITION BY ticker ORDER BY trade_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS prev_day_close,
        now() AS loaded_at
    FROM (
        SELECT
            ticker, currency_name, base_currency_symbol, trade_date,
            toFloat64(close_price) AS close_price,
            toFloat64(close_price * volume) AS turnover_usd,
            transactions_count, daily_return_pct, volatility_pct
        FROM dwh.dm_crypto_daily FINAL
        WHERE trade_date >= toStartOfMonth(toDate('{trade_date}')) - INTERVAL 7 DAY
          AND trade_date <= toDate('{trade_date}')
    )
    QUALIFY trade_date = toDate('{trade_date}');
    """

    ch_url = f"{ch_conn.host.rstrip('/')}:{ch_conn.port or 8123}/"
    response = requests.post(
        ch_url,
        params={"database": "dwh"},
        data=query.encode("utf-8"),
        auth=(ch_conn.login, ch_conn.password),
        timeout=30,
    )
    response.raise_for_status()
    logging.info(f"Аналитическая витрина dwh.dm_crypto_analytics рассчитана за {trade_date}")


default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="massive_daily_bars_elt",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),  # Поставь дату, с которой хочешь набрать историю
    schedule="@daily",
    catchup=True,  # Включен backfill! Airflow сам догрузит дни с start_date до вчерашнего дня
    max_active_runs=1,  # ВАЖНО: выполняем строго по 1 дню за раз, чтобы не превысить 5 запросов/мин!
    tags=["roadmappers", "pet_project", "daily_bars"],
) as dag:

    start = EmptyOperator(task_id="start")

    extract_bars = PythonOperator(
        task_id="extract_bars_to_minio",
        python_callable=extract_bars_to_minio,
    )

    load_bars_pg = PythonOperator(
        task_id="load_bars_minio_to_postgres",
        python_callable=load_bars_minio_to_postgres,
    )

    load_ch = PythonOperator(
        task_id="load_postgres_to_clickhouse",
        python_callable=load_postgres_to_clickhouse,
    )

    build_mart = PythonOperator(
        task_id="build_clickhouse_analytics_mart",
        python_callable=build_clickhouse_analytics_mart,
    )

    end = EmptyOperator(task_id="end")

    start >> extract_bars >> load_bars_pg >> load_ch >>  build_mart >> end
