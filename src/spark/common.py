"""Shared Spark setup: SparkSession with S3 access and the S3 paths of the project.

Same s3a configuration as lab 07 (temporary credentials from the shell, path-style access on SeaweedFS).
Layout: s3a://<bucket>/<prefix>/{bronze,quarantine,silver,gold}/...
For a test without S3, set PROJECT_BASE to a local directory (and leave AWS_S3_ENDPOINT unset).
"""

import os

from pyspark.sql import SparkSession

# same order as src/env.sh
BUCKET = os.environ.get("S3_BUCKET") or os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE", "")
PREFIX = os.environ.get("S3_PREFIX", "project")
BASE = os.environ.get("PROJECT_BASE", f"s3a://{BUCKET}/{PREFIX}")


def path(*parts):
    """Path of a dataset under the project prefix, e.g. path("silver", "stations")."""
    return "/".join([BASE, *parts])


def get_spark(app_name, extra_conf=None):
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")  # tiny data: the default 200 only adds overhead
    )
    if "AWS_S3_ENDPOINT" in os.environ:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    for key, value in (extra_conf or {}).items():  # e.g. the Iceberg catalog of iceberg_gold.py
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
