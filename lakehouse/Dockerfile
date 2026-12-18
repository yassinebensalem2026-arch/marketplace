# Spark 3.5 + Delta 3.2 + connecteurs Kafka / S3A (MinIO) / JDBC. Les jars sont téléchargés UNE FOIS à la construction de l'image
# (accès Maven Central requis au `docker compose build`), jamais au démarrage : le lancement ne dépend plus du réseau.
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl ca-certificates && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/default-java-17 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java-17
WORKDIR /app
COPY lakehouse/requirements.txt .
RUN pip install -r requirements.txt
RUN set -eux; J=$(python -c "import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),'jars'))"); M=https://repo1.maven.org/maven2; \
    for u in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
      io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; do curl -fsSL "$M/$u" -o "$J/$(basename $u)"; done
COPY lakehouse/jobs /app/jobs
COPY libs/market_common /app/libs/market_common
RUN pip install /app/libs/market_common
ENV PYTHONPATH=/app
CMD ["python", "-m", "jobs.streaming_app"]
