import os
import tempfile
from pyspark.sql import SparkSession

DEFAULT_S3_ENDPOINT = "https://s3-storagegrid.isw.la"


def create_spark_session(app_name: str, aws_access_key: str = None, aws_secret_key: str = None, endpoint: str = DEFAULT_S3_ENDPOINT):
    # Use a standard temp directory that exists on all cluster nodes
    local_dir = "/tmp/spark-local"
    os.makedirs(local_dir, exist_ok=True)
    s3a_temp_dir = os.path.join(local_dir, "s3a-temp")
    os.makedirs(s3a_temp_dir, exist_ok=True)

    spark_builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.local.dir", local_dir) \
        .config("spark.hadoop.fs.s3a.fast.upload.buffer", "bytebuffer") \
        .config("spark.hadoop.fs.s3a.multipart.size", "10485760") \
        .config("spark.jars", "/opt/spark/jars/mssql-jdbc-9.4.1.jre8.jar") \
        .config("spark.eventLog.enabled", "false") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2") \
        .config("spark.sql.parquet.int96RebaseModeInWrite", "LEGACY") \
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "LEGACY") \
        .config("spark.sql.parquet.int96RebaseModeInRead", "LEGACY") \
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "LEGACY") \
        .config("spark.sql.legacy.parquet.int96RebaseModeInWrite", "LEGACY") \
        .config("spark.sql.legacy.parquet.datetimeRebaseModeInWrite", "LEGACY") \
        .config("spark.sql.legacy.parquet.int96RebaseModeInRead", "LEGACY") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.driver.extraClassPath", "/opt/spark/jars/*.jar") \
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)

    if aws_access_key and aws_secret_key:
        spark_builder = spark_builder \
            .config("spark.hadoop.fs.s3a.access.key", aws_access_key) \
            .config("spark.hadoop.fs.s3a.secret.key", aws_secret_key)

    spark = spark_builder.getOrCreate()
    spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
    spark.conf.set("spark.sql.legacy.parquet.datetimeRebaseModeInWrite", "CORRECTED")
    spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")

    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hadoop_conf.set("fs.s3a.path.style.access", "true")
    hadoop_conf.set("fs.s3a.endpoint", endpoint)
    hadoop_conf.set("fs.s3a.local.dir", local_dir)
    hadoop_conf.set("fs.s3a.multipart.temp.dir", s3a_temp_dir)
    hadoop_conf.set("fs.s3a.fast.upload.buffer", "bytebuffer")
    hadoop_conf.set("fs.s3a.multipart.size", "10485760")

    if aws_access_key and aws_secret_key:
        hadoop_conf.set("fs.s3a.access.key", aws_access_key)
        hadoop_conf.set("fs.s3a.secret.key", aws_secret_key)

    return spark
