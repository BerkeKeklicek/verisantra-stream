FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python \
    SPARK_PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Download the Kafka connector at build time, not on every start.
RUN python -c "import os; from pyspark.sql import SparkSession; \
SparkSession.builder.config('spark.jars.packages', os.environ['SPARK_PACKAGES']).getOrCreate().stop()"

COPY jobs ./jobs
CMD spark-submit --master "local[*]" --driver-memory 2g \
    --packages "$SPARK_PACKAGES" \
    --py-files jobs/movement.py \
    jobs/stream_odds.py
