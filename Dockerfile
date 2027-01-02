FROM apache/airflow:2.10.3-python3.11

# Переключаемся на пользователя airflow (устанавливать пакеты от root в образ Airflow строго запрещено!)
USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt