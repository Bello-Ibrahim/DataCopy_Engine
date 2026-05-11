import argparse
import datetime

from dateutil.relativedelta import relativedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StringType


def iter_months(start_date: datetime.date, end_date: datetime.date):
    current = start_date.replace(day=1)
    end = end_date.replace(day=1)
    while current <= end:
        yield current
        current = (current + relativedelta(months=1)).replace(day=1)


def table_for_month(dt: datetime.date) -> str:
    return f"data_{dt:%Y%m}"


def read_existing_parquet(spark: SparkSession, path: str):
    try:
        return spark.read.parquet(path)
    except Exception:
        return None


def build_jdbc_url(args):
    if args.mssql_connection:
        return args.mssql_connection

    missing = [
        name
        for name in ("mssql_host", "mssql_database", "mssql_user", "mssql_password")
        if not getattr(args, name)
    ]
    if missing:
        raise ValueError(
            "Either --mssql-connection or --mssql-host/--mssql-database/--mssql-user/--mssql-password must be provided"
        )

    return (
        f"jdbc:sqlserver://{args.mssql_host}:{args.mssql_port};"
        f"databaseName={args.mssql_database};"
        f"user={args.mssql_user};"
        f"password={args.mssql_password}"
    )


def fetch_complete_data(spark: SparkSession, jdbc_url: str, table: str, start_date: datetime.datetime, end_date: datetime.datetime):
    start_str = start_date.strftime("%Y-%m-%d %H:%M:%S")
    end_str = end_date.strftime("%Y-%m-%d %H:%M:%S")
    query = (
        f"(SELECT * FROM {table} "
        f"WHERE datetime_req >= '{start_str}' AND datetime_req < '{end_str}') AS t"
    )
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", query)
        .option("fetchsize", "10000")
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .load()
    )


def ensure_missing_records_written(
    spark: SparkSession,
    jdbc_url: str,
    storage_root: str,
    start_date: datetime.date,
    end_date: datetime.date,
):
    for month in iter_months(start_date, end_date):
        table_name = table_for_month(month)
        month_start = datetime.datetime.combine(month, datetime.time.min)
        next_month = month_start + relativedelta(months=1)

        storage_path = f"{storage_root.rstrip('/')}/{table_name}"
        parquet_path = f"{storage_path}/data.parquet"

        existing = read_existing_parquet(spark, parquet_path)
        complete = fetch_complete_data(spark, jdbc_url, table_name, month_start, next_month)

        if complete.rdd.isEmpty():
            print(f"No complete data found for table {table_name}")
            continue

        complete = complete.withColumn("tran_nr", col("tran_nr").cast(StringType()))

        if existing is not None and "tran_nr" in existing.columns:
            existing = existing.withColumn("tran_nr", col("tran_nr").cast(StringType()))
            missing = complete.join(existing.select("tran_nr"), on="tran_nr", how="left_anti")
        else:
            missing = complete

        if missing.rdd.isEmpty():
            print(f"No missing records for {table_name}")
            continue

        if existing is None:
            output = missing
        else:
            output = existing.unionByName(missing, allowMissingColumns=True).dropDuplicates(["tran_nr"])

        output.write.mode("overwrite").parquet(parquet_path)
        missing_count = missing.count()
        print(f"Wrote {missing_count} missing records to {parquet_path}")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Sync missing records from MSSQL monthly partitioned tables to storage grid parquet files."
    )
    parser.add_argument("--start-date", required=True, help="Start date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, help="End date (YYYY-MM-DD)")
    parser.add_argument("--mssql-connection", help="JDBC connection URL for MSSQL")
    parser.add_argument("--mssql-host", help="MSSQL hostname or IP")
    parser.add_argument("--mssql-port", type=int, default=1433, help="MSSQL port")
    parser.add_argument("--mssql-database", help="MSSQL database name")
    parser.add_argument("--mssql-user", help="MSSQL username")
    parser.add_argument("--mssql-password", help="MSSQL password")
    parser.add_argument(
        "--storage-root",
        required=True,
        help="Root path on storage grid or S3 bucket prefix (e.g. s3://bucket/prefix)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    start_date = datetime.datetime.strptime(args.start_date, "%Y-%m-%d").date()
    end_date = datetime.datetime.strptime(args.end_date, "%Y-%m-%d").date()

    spark = SparkSession.builder.appName("sync_missing_records").getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    jdbc_url = build_jdbc_url(args)
    ensure_missing_records_written(spark, jdbc_url, args.storage_root, start_date, end_date)

    spark.stop()


if __name__ == "__main__":
    main()
