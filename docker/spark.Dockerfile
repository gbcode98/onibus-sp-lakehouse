# Spark 4.1 é a versão mais nova com runtime oficial do Iceberg (iceberg-spark-runtime-4.1).
FROM apache/spark:4.1.4-java21-python3

ARG ICEBERG_VERSION=1.12.0
ARG SPARK_VERSION=4.1.4
ARG KAFKA_CLIENTS_VERSION=3.9.1
ARG COMMONS_POOL_VERSION=2.12.1
ARG MAVEN=https://repo1.maven.org/maven2

USER root

# Jars baixados na construção da imagem: o job não depende da internet para subir.
# Iceberg (runtime + S3FileIO) e o conector Kafka com as dependências que o Spark não traz.
# Um de cada vez e com novas tentativas: o Maven Central responde 429 a rajadas do CI. Quando ele
# falha, o jar vem do espelho gratuito do Maven Central mantido pelo Google.
COPY docker/baixar_jars.py /tmp/baixar_jars.py
RUN python3 /tmp/baixar_jars.py /opt/spark/jars \
        ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar \
        ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
        ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/${SPARK_VERSION}/spark-sql-kafka-0-10_2.13-${SPARK_VERSION}.jar \
        ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.13-${SPARK_VERSION}.jar \
        ${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar \
        ${MAVEN}/org/apache/commons/commons-pool2/${COMMONS_POOL_VERSION}/commons-pool2-${COMMONS_POOL_VERSION}.jar \
    && rm /tmp/baixar_jars.py

# O checkpoint do streaming fica num volume; a pasta nasce com o dono certo.
RUN mkdir -p /checkpoints && chown spark:spark /checkpoints
USER spark

WORKDIR /app
COPY src ./src
ENV PYTHONPATH=/app/src

CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/app/src/onibus/silver.py"]
