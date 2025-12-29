FROM apache/airflow:2.10.2

USER root

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
  openjdk-17-jre-headless \
  procps \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

RUN pip install --no-cache-dir \
  apache-airflow==2.10.2 \
  pyspark==3.5.0 \
  apache-airflow-providers-apache-spark \
  apache-airflow-providers-amazon \
  apache-airflow-providers-postgres \
  apache-airflow-providers-snowflake \
  snowflake-connector-python \
  pandas