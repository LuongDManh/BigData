# Custom Multi-Arch (x86_64 / ARM64) Airflow 2.10.4 image with kubectl + boto3 + clickhouse-connect
# Build & push to personal Docker Hub on vm-1:
#   docker build -t <dockerhub_user>/bdsp-airflow-k8s:2.10.4 -f infra/docker/airflow-arm64.Dockerfile .
#   docker push <dockerhub_user>/bdsp-airflow-k8s:2.10.4
FROM apache/airflow:2.10.4-python3.11

ARG TARGETARCH=amd64

USER root
RUN curl -fsSL -o /usr/local/bin/kubectl \
      "https://dl.k8s.io/release/v1.31.4/bin/linux/${TARGETARCH}/kubectl" && \
    chmod +x /usr/local/bin/kubectl

USER airflow
RUN pip install --no-cache-dir \
      boto3==1.35.90 \
      requests==2.32.3 \
      clickhouse-connect==0.8.9
