# Image locale : Python 3.11 + Java 17 (requis par Spark) + PySpark
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --default-timeout=300 --retries 10 -r /tmp/requirements.txt

WORKDIR /app
