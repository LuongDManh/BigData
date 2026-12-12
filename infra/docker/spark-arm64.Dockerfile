# Custom Multi-Arch (x86_64 / ARM64) Spark 3.5.3 image with Apache Iceberg 1.7.1 (+ AWS SDK v2 bundle),
# Hadoop 3.3.4 S3A, Kafka & ClickHouse JDBC.
# Build & push to personal Docker Hub on vm-1:
#   docker build -t <dockerhub_user>/bdsp-spark-lakehouse:3.5.3 -f infra/docker/spark-arm64.Dockerfile .
#   docker push <dockerhub_user>/bdsp-spark-lakehouse:3.5.3
FROM apache/spark:3.5.3-python3

USER root

ENV SPARK_JARS_DIR=/opt/spark/jars

# Download pinned Lakehouse (Iceberg Spark runtime + Iceberg AWS SDK v2 bundle for S3FileIO),
# Hadoop S3A, Kafka, and ClickHouse connector JARs
RUN curl -fsSL -o ${SPARK_JARS_DIR}/iceberg-spark-runtime-3.5_2.12-1.7.1.jar \
      https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.1/iceberg-spark-runtime-3.5_2.12-1.7.1.jar && \
    curl -fsSL -o ${SPARK_JARS_DIR}/iceberg-aws-bundle-1.7.1.jar \
      https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.7.1/iceberg-aws-bundle-1.7.1.jar && \
    curl -fsSL -o ${SPARK_JARS_DIR}/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSL -o ${SPARK_JARS_DIR}/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    curl -fsSL -o ${SPARK_JARS_DIR}/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSL -o ${SPARK_JARS_DIR}/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSL -o ${SPARK_JARS_DIR}/kafka-clients-3.5.1.jar \
      https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar && \
    curl -fsSL -o ${SPARK_JARS_DIR}/commons-pool2-2.11.1.jar \
      https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar && \
    curl -fsSL -o ${SPARK_JARS_DIR}/clickhouse-jdbc-0.7.1-all.jar \
      https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.7.1/clickhouse-jdbc-0.7.1-all.jar

RUN pip install --no-cache-dir \
      boto3==1.35.90 \
      clickhouse-connect==0.8.9 \
      requests==2.32.3 \
      lz4==4.3.3

USER 185
WORKDIR /opt/bdsp
