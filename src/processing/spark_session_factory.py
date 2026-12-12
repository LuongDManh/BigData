"""Shared SparkSession builder for Lakekeeper Iceberg REST Catalog + SeaweedFS S3A."""

from __future__ import annotations

import os
from pyspark.sql import SparkSession


def build_lakehouse_spark(app_name: str, local_mode: bool = False) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    if local_mode:
        return (
            builder.master("local[2]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.parquet.compression.codec", "zstd")
            .getOrCreate()
        )

    s3_endpoint = os.getenv("S3_ENDPOINT", "http://seaweedfs-s3.bdsp.svc.cluster.local:8333")
    s3_access = os.getenv("S3_ACCESS_KEY", "")
    s3_secret = os.getenv("S3_SECRET_KEY", "")
    s3_region = os.getenv("AWS_REGION", "us-east-1")
    os.environ.setdefault("AWS_REGION", s3_region)
    lakekeeper_uri = os.getenv("LAKEKEEPER_URI", "http://lakekeeper.bdsp.svc.cluster.local:8181/catalog")
    warehouse = os.getenv("LAKEKEEPER_WAREHOUSE", "lakehouse")

    return (
        builder.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", lakekeeper_uri)
        .config("spark.sql.catalog.lakehouse.warehouse", warehouse)
        .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lakehouse.client.region", s3_region)
        .config("spark.sql.catalog.lakehouse.s3.endpoint", s3_endpoint)
        .config("spark.sql.catalog.lakehouse.s3.access-key-id", s3_access)
        .config("spark.sql.catalog.lakehouse.s3.secret-access-key", s3_secret)
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", s3_access)
        .config("spark.hadoop.fs.s3a.secret.key", s3_secret)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .getOrCreate()
    )
