FROM apache/airflow:3.1.8

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

COPY scripts_airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64