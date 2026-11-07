FROM apache/airflow:3.3.1

ARG AIRFLOW_VERSION=3.3.1
ARG PYTHON_VERSION=3.13

COPY infrastructure/images/airflow/requirements.txt /requirements.txt

RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
