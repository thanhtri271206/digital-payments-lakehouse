FROM python:3.12-slim-bookworm

COPY --from=ghcr.io/astral-sh/uv:0.12.3 /uv /usr/local/bin/uv

LABEL maintainer="Digital Payments Lakehouse" \
      description="Apache Spark 3.5.3 with Delta Lake 3.2.0 and MinIO S3A for Lakehouse Ingestion"

ENV JAVA_HOME=/usr/lib/jvm/default-java \
    SPARK_HOME=/opt/spark-env/lib/python3.12/site-packages/pyspark \
    PATH=/opt/spark-env/bin:$PATH \
    UV_PROJECT_ENVIRONMENT=/opt/spark-env \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONPATH=/app/src:$PYTHONPATH \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    DEBIAN_FRONTEND=noninteractive

# Bookworm provides Java 17; do not inherit a moving distribution-default JRE.
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
        procps && \
    rm -rf /var/lib/apt/lists/* && \
    ln -s "$(dirname "$(dirname "$(readlink -f /usr/bin/java)")")" /usr/lib/jvm/default-java

WORKDIR /app

# The app environment omits the Spark group; this image has its own locked venv.
COPY pyproject.toml uv.lock README.md ./
COPY src ./src
RUN uv sync --locked --no-dev --group spark --no-editable --no-cache

# Pre-fetch required Spark Maven packages during image build so startup is instant and offline-ready
RUN python3 -c "\
from pyspark.sql import SparkSession; \
spark = SparkSession.builder.master('local[1]') \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262') \
    .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension') \
    .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog') \
    .getOrCreate(); \
spark.stop()"

# Copy cached jars from ivy cache to pyspark jars for offline and instant execution
RUN cp /root/.ivy2/jars/*.jar "$SPARK_HOME/jars/"

CMD ["tail", "-f", "/dev/null"]
