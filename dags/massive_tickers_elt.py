"""
## **First real task Roadmappers**
 
Этот DAG:
- выгружает данные из API
- сохраняет их в файлы
- параллельно считает количество файлов и количество строк в этих файлах
 
Используется как учебный пример.
 
"""
 
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.hooks.base import BaseHook
from datetime import datetime
import requests
from airflow.models import Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
import io
import csv
import logging
import json


def extract_to_minio(**context):
    config = Variable.get('massive_api_config', deserialize_json=True) 
    count_1000 = config['count_1000']
    tickers = config.get('tickers')
    
 
    conn = BaseHook.get_connection("massive_id") ## Получаем connection по conn_id
 
    base_url = conn.host ## Берём значение хоста
    
    params = {
        "limit": count_1000,
        "apiKey": conn.password,
    }
    response = requests.get(f"{base_url}{tickers}", params=params, timeout=15) ## Подставляем значение хоста
    response.raise_for_status()
    data = response.json()
 

    execution_date = context["ds"]
    s3_key = f"raw/massive_api/{execution_date}/data.json"
    bucket_name = config.get('bucket_name')
    s3_hook = S3Hook(aws_conn_id="minio_id")

    if not s3_hook.check_for_bucket(bucket_name):
        s3_hook.create_bucket(bucket_name=bucket_name)

    s3_hook.load_string(
        string_data=json.dumps(data.get("results", []), ensure_ascii=False),
        key=s3_key,
        bucket_name=bucket_name,
        replace=True,  # Гарантирует идемпотентность при перезапуске
    )
    logging.info(f"Данные успешно загружены в s3://{bucket_name}/{s3_key}")


def load_minio_to_postgres(**context):
    config = Variable.get('massive_api_config', deserialize_json=True) 
    bucket_name = config.get("bucket_name")
    execution_date = context["ds"]
    s3_key = f"raw/massive_api/{execution_date}/data.json"

    # 1. Читаем файл из MinIO
    s3_hook = S3Hook(aws_conn_id="minio_id")
    if not s3_hook.check_for_key(key=s3_key, bucket_name=bucket_name):
        logging.warning(f"Файл {s3_key} не найден в MinIO. Загрузка в Postgres пропущена.")
        return

    raw_data = s3_hook.read_key(key=s3_key, bucket_name=bucket_name)
    records = json.loads(raw_data)

    if not records:
        logging.info("Список записей пуст.")
        return

    # 2. Готовим CSV-буфер в памяти для быстрой команды COPY
    columns = [
        "ticker", "name", "market", "locale", "active",
        "currency_symbol", "currency_name", "base_currency_symbol", "base_currency_name"
    ]
    csv_buffer = io.StringIO()
    writer = csv.writer(csv_buffer, delimiter="\t", quoting=csv.QUOTE_MINIMAL)

    for row in records:
        writer.writerow([
            row.get("ticker"),
            row.get("name"),
            row.get("market"),
            row.get("locale"),
            row.get("active"),
            row.get("currency_symbol"),
            row.get("currency_name"),
            row.get("base_currency_symbol"),
            row.get("base_currency_name"),
        ])
    csv_buffer.seek(0)

    # 3. Загружаем в stage через COPY и делаем идемпотентный Upsert в ods
    pg_hook = PostgresHook(postgres_conn_id="postgres_dwh")
    conn = pg_hook.get_conn()
    
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE stage.tickers;")
            cur.copy_expert(
                f"COPY stage.tickers ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv, DELIMITER E'\\t', NULL '')",
                csv_buffer
            )

            upsert_sql = """
                INSERT INTO ods.tickers (
                    ticker, name, market, locale, active,
                    currency_symbol, currency_name, base_currency_symbol, base_currency_name, updated_at
                )
                SELECT DISTINCT ON (ticker)
                    ticker, name, market, locale, active,
                    currency_symbol, currency_name, base_currency_symbol, base_currency_name, CURRENT_TIMESTAMP
                FROM stage.tickers
                WHERE ticker IS NOT NULL
                ON CONFLICT (ticker) DO UPDATE SET
                    name = EXCLUDED.name,
                    market = EXCLUDED.market,
                    locale = EXCLUDED.locale,
                    active = EXCLUDED.active,
                    currency_symbol = EXCLUDED.currency_symbol,
                    currency_name = EXCLUDED.currency_name,
                    base_currency_symbol = EXCLUDED.base_currency_symbol,
                    base_currency_name = EXCLUDED.base_currency_name,
                    updated_at = CURRENT_TIMESTAMP;
            """
            cur.execute(upsert_sql)
        conn.commit()
        logging.info(f"Успешно загружено и обновлено {len(records)} записей в ods.tickers")
    except Exception as e:
        conn.rollback()
        logging.error(f"Ошибка при загрузке в Postgres: {e}")
        raise
    finally:
        conn.close()
 
with DAG(
    dag_id="massive_stocks_elt",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["roadmappers"]
) as dag:
 
    dag.doc_md = __doc__
 
    start = EmptyOperator(task_id="start")
 
    extract_api = PythonOperator(
        task_id="extract_to_minio",
        python_callable=extract_to_minio
    )

    load_pg = PythonOperator(
        task_id="load_minio_to_postgres",
        python_callable=load_minio_to_postgres
    )
 
    end = EmptyOperator(task_id="end")
 
    start >> extract_api >> load_pg >> end