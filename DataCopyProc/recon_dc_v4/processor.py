import json
import time
import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Optional, Any, Dict, List
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, to_date, year, month, dayofmonth, date_format, row_number, desc
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.window import Window
import logging

from config import load_pipeline_config, resolve_credentials
from spark_session import create_spark_session
from validation import validate_pipeline_data, DataValidator
from missing_records import analyze_missing_records, MissingRecordsHandler
from deduplication import deduplicate_data, deduplicate_sources, DeduplicationEngine

logger = logging.getLogger(__name__)

class EnhancedPipelineProcessor:
    def __init__(self, config_connection: Dict[str, Any], pipeline_name: str, run_id: str = None, manual_config: Dict[str, Any] = None):
        self.config_connection = config_connection
        print(self.config_connection)
        self.pipeline_name = pipeline_name
        self.run_id = run_id or str(uuid.uuid4())
        self.pipeline_config = manual_config
        self.spark = create_spark_session(app_name=f"pipeline-{pipeline_name}-{self.run_id[:8]}")
        self.start_time = None
        self.end_time = None
        self.yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")

    def load_manual_config(self, config: Dict[str, Any]):
        self.pipeline_config = config.copy()
        self.pipeline_config["pipeline_name"] = self.pipeline_name
        self.pipeline_config.setdefault("merge_conditions", [])
        self.pipeline_config.setdefault("current_max_id", 0)
        self.pipeline_config.setdefault("write_mode", "append")
        self.pipeline_config.setdefault("max_records_per_run", 10000)
        self.pipeline_config = self._resolve_dynamic_config(self.pipeline_config)
        return self.pipeline_config

    def read_configuration(self) -> Dict[str, Any]:
        if self.pipeline_config and self.pipeline_config.get("source_config") is not None:
            return self.pipeline_config

        self.pipeline_config = load_pipeline_config(self.spark, self.config_connection, self.pipeline_name)
        if self.pipeline_config is not None:
            self.pipeline_config = self._resolve_dynamic_config(self.pipeline_config)
        return self.pipeline_config

    def _safe_float(self, value: Any) -> float:
        if value is None:
            return 0.0
        if isinstance(value, Decimal):
            return float(value)
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0

    def _format_duration(self, seconds: float) -> str:
        if seconds is None:
            return "N/A"
        td = timedelta(seconds=self._safe_float(seconds))
        parts = []
        if td.days:
            parts.append(f"{td.days}d")
        hours, remainder = divmod(td.seconds, 3600)
        minutes, secs = divmod(remainder, 60)
        if hours:
            parts.append(f"{hours}h")
        if minutes:
            parts.append(f"{minutes}m")
        parts.append(f"{secs:.2f}s")
        return " ".join(parts)

    def _resolve_target_config(self):
        target_config = json.loads(self.pipeline_config["target_config"]) if isinstance(self.pipeline_config["target_config"], str) else self.pipeline_config["target_config"]
        target_config = self._resolve_dynamic_config(target_config)
        return resolve_credentials(target_config)

    def _prepare_data_for_date_partitioning(self, df):
        date_column = self.pipeline_config.get("date_column")
        if not date_column or date_column not in df.columns:
            return df
        return df.withColumn("year", year(col(date_column))) \
            .withColumn("month", month(col(date_column))) \
            .withColumn("day", dayofmonth(col(date_column))) \
            .withColumn("date_str", date_format(col(date_column), "yyyy-MM-dd"))

    def _get_jdbc_table_columns(self, target_config: Dict[str, Any]) -> List[str]:
        table_name = target_config["table"]
        jdbc_options = {
            "url": target_config["url"],
            "query": f"SELECT * FROM {table_name} WHERE 1=0"
        }
        jdbc_options.update(target_config.get("properties", {}))
        schema_df = self.spark.read.format("jdbc").options(**jdbc_options).load()
        return schema_df.columns

    def _build_template_context(self) -> Dict[str, Any]:
        now = datetime.now()
        return {
            "date": now.strftime("%Y-%m-%d"),
            "run_date": now.strftime("%Y_%m_%d"),
            "today": now.strftime("%Y-%m-%d"),
            "yesterday": (now - timedelta(days=1)).strftime("%Y-%m-%d"),
            "year": now.strftime("%Y"),
            "month": now.strftime("%m"),
            "day": now.strftime("%d"),
            "hour": now.strftime("%H"),
            "minute": now.strftime("%M"),
            "second": now.strftime("%S"),
            "timestamp": now.strftime("%Y-%m-%d %H:%M:%S"),
            "pipeline_name": self.pipeline_name,
            "run_id": self.run_id,
            "current_max_id": self.pipeline_config.get("current_max_id", 0)
        }

    def _render_template(self, value: Any) -> Any:
        if isinstance(value, str) and "{" in value and "}" in value:
            try:
                return value.format(**self._build_template_context())
            except Exception:
                return value
        return value

    def _resolve_dynamic_config(self, config: Any) -> Any:
        if isinstance(config, dict):
            return {key: self._resolve_dynamic_config(value) for key, value in config.items()}
        if isinstance(config, list):
            return [self._resolve_dynamic_config(item) for item in config]
        if isinstance(config, str):
            return self._render_template(config)
        return config

    def _get_validation_schema(self):
        return StructType([
            StructField("pipeline_name", StringType(), True),
            StructField("run_id", StringType(), True),
            StructField("validation_status", StringType(), True),
            StructField("source_validation", StringType(), True),
            StructField("destination_validation", StringType(), True),
            StructField("cross_validation", StringType(), True),
            StructField("quality_validation", StringType(), True),
            StructField("all_issues", StringType(), True),
            StructField("validation_timestamp", StringType(), True)
        ])

    def _write_validation_report(self, validation_result: Dict[str, Any]):
        if not isinstance(validation_result, dict):
            validation_result = {
                "overall_status": "failed",
                "all_issues": ["Invalid validation result format"],
                "source_validation": {},
                "destination_validation": {},
                "cross_validation": {},
                "quality_validation": {}
            }
        
        report_data = {
            "pipeline_name": self.pipeline_name,
            "run_id": self.run_id,
            "validation_status": validation_result.get("overall_status", "unknown"),
            "source_validation": json.dumps(validation_result.get("source_validation", {})),
            "destination_validation": json.dumps(validation_result.get("destination_validation", {})),
            "cross_validation": json.dumps(validation_result.get("cross_validation", {})),
            "quality_validation": json.dumps(validation_result.get("quality_validation", {})),
            "all_issues": json.dumps(validation_result.get("all_issues", [])),
            "validation_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        validation_df = self.spark.createDataFrame([report_data], schema=self._get_validation_schema())
        validation_df.write.format("jdbc") \
            .option("url", self.config_connection["url"]) \
            .option("dbtable", "pipeline_validation") \
            .options(**self.config_connection["properties"]) \
            .mode("append") \
            .save()

    def _read_jdbc_source_incremental(self, source_config: Dict[str, Any]) -> Any:
        try:
            incremental_query = source_config.get("query") or source_config.get("source_query") or self.pipeline_config.get("source_query")
            if not incremental_query:
                raise ValueError("JDBC source configuration requires a 'query' or 'source_query' field in source_config or pipeline_config")

            # Determine driver class based on source type
            source_type = source_config.get("type") or self.pipeline_config.get("source_type")
            if source_type == "postgresql":
                driver_class = "org.postgresql.Driver"
            elif source_type == "mysql":
                driver_class = "com.mysql.cj.jdbc.Driver"
            elif source_type == "mssql":
                driver_class = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
            else:
                driver_class = None

            # Apply incremental offset filter for JDBC sources if a unique identifier exists
            unique_id = self.pipeline_config.get("unique_identifier")
            current_max_id = self.pipeline_config.get("current_max_id")
            if unique_id and current_max_id is not None:
                wrapped_query = f"SELECT * FROM ({incremental_query}) src WHERE src.{unique_id} > {current_max_id}"
                incremental_query = wrapped_query

            jdbc_options = {
                "url": source_config["url"],
                "query": incremental_query,
            }
            if driver_class:
                jdbc_options["driver"] = driver_class

            if source_config.get("properties"):
                jdbc_options.update(source_config["properties"])

            return self.spark.read.format("jdbc") \
                .options(**jdbc_options) \
                .load() \
                .withColumn("_source_name", lit(source_config.get("name", "jdbc_source")))

        except Exception as e:
            raise RuntimeError(f"Failed to read JDBC source '{source_config.get('name', 'jdbc_source')}': {e}") from e

    def _read_file_source_incremental(self, source_config: Dict[str, Any], source_type: str) -> Any:
        source_config = self._resolve_dynamic_config(source_config)
        path = source_config["path"]
        reader = self.spark.read
        if source_type == "csv":
            reader = reader.option("header", source_config.get("header", "true"))
            df = reader.csv(path)
        elif source_type == "parquet":
            df = reader.parquet(path)
        elif source_type == "json":
            df = reader.json(path)
        else:
            raise ValueError(f"Unsupported source type: {source_type}")

        unique_id = self.pipeline_config["unique_identifier"]
        return df.filter(col(unique_id) > self.pipeline_config["current_max_id"]).orderBy(unique_id).limit(self.pipeline_config["max_records_per_run"]).withColumn("_source_name", lit(source_config.get("name", "file_source")))

    def _read_s3_source(self, source_config: Dict[str, Any]) -> Any:
        source_config = self._resolve_dynamic_config(source_config)
        source_config = resolve_credentials(source_config)
        path = f"s3a://{source_config['path'].lstrip('/')}"
        reader = self.spark.read
        file_format = source_config.get("format", "parquet")
        if file_format == "parquet":
            df = reader.parquet(path)
        elif file_format == "csv":
            df = reader.option("header", "true").csv(path)
        elif file_format == "json":
            df = reader.json(path)
        else:
            raise ValueError(f"Unsupported S3 source format: {file_format}")

        unique_id = self.pipeline_config["unique_identifier"]
        return df.filter(col(unique_id) > self.pipeline_config["current_max_id"]).orderBy(unique_id).limit(self.pipeline_config["max_records_per_run"]).withColumn("_source_name", lit(source_config.get("name", "s3_source")))

    def _read_multiple_sources(self) -> Dict[str, Any]:
        try:
            raw_source = self.pipeline_config["source_config"]
            source_configs = json.loads(raw_source) if isinstance(raw_source, str) else raw_source
            if not isinstance(source_configs, list):
                source_configs = [source_configs]

            sources = {}
            for index, source_config in enumerate(source_configs):
                source_config = self._resolve_dynamic_config(source_config)
                source_config = resolve_credentials(source_config)
                source_type = source_config.get("type", self.pipeline_config["source_type"])
                source_name = source_config.get("name", f"source_{index}")

                try:
                    if source_type == "jdbc":
                        df = self._read_jdbc_source_incremental(source_config)
                    elif source_type in ["csv", "parquet", "json"]:
                        df = self._read_file_source_incremental(source_config, source_type)
                    elif source_type in ["s3", "storagegrid"]:
                        df = self._read_s3_source(source_config)
                    else:
                        raise ValueError(f"Unsupported source type: {source_type}")
                except Exception as inner_e:
                    raise RuntimeError(f"Failed to load source '{source_name}': {inner_e}") from inner_e

                sources[source_name] = df

            return sources

        except Exception as e:
            raise RuntimeError(f"Error preparing source configuration: {e}") from e

    def _merge_data_sources(self, sources: Dict[str, Any]):
        if len(sources) == 1:
            return list(sources.values())[0]

        unique_id = self.pipeline_config["unique_identifier"]
        join_type = self.pipeline_config.get("join_type", "inner")
        merged = None

        for source_name, df in sources.items():
            if merged is None:
                merged = df
            else:
                merged = merged.join(df, on=[unique_id], how=join_type)

        return merged

    def read_data_sources_incremental(self) -> Dict[str, Any]:
        self.read_configuration()
        sources = self._read_multiple_sources()
        df = self._merge_data_sources(sources)
        df = self._prepare_data_for_date_partitioning(df)

        # Deduplicate across sources if configured
        if self.pipeline_config.get("deduplicate_sources", False):
            df = deduplicate_sources(self.spark, sources, self.pipeline_config, "keep_latest")

        if df.count() > 0:
            new_max_id = int(df.agg(F.max(col(self.pipeline_config["unique_identifier"]))).first()[0] or self.pipeline_config["current_max_id"])
            self.pipeline_config["new_max_id"] = new_max_id
        else:
            self.pipeline_config["new_max_id"] = self.pipeline_config.get("current_max_id", 0)

        return {"merged": df}

    def _write_jdbc_target_partitioned(self, df, target_config: Dict[str, Any]):
        clean_df = df
        for drop_col in ["_source_name", "year", "month", "day"]:
            if drop_col in clean_df.columns:
                clean_df = clean_df.drop(drop_col)

        target_config = resolve_credentials(target_config)
        destination_columns = self._get_jdbc_table_columns(target_config)
        common_columns = [c for c in clean_df.columns if c in destination_columns]

        if not common_columns:
            raise ValueError(
                f"No columns from source match destination table '{target_config.get('table')}'. "
                f"Source columns: {clean_df.columns}; destination columns: {destination_columns}"
            )

        clean_df = clean_df.select(*common_columns)

        unique_id = self.pipeline_config["unique_identifier"]
        min_value = clean_df.select(F.min(col(unique_id))).first()[0]
        max_value = clean_df.select(F.max(col(unique_id))).first()[0]

        clean_df.write.format("jdbc") \
            .option("url", target_config["url"]) \
            .option("dbtable", target_config["table"]) \
            .option("partitionColumn", unique_id) \
            .option("lowerBound", str(min_value or 0)) \
            .option("upperBound", str(max_value or 0)) \
            .option("numPartitions", 16) \
            .options(**target_config.get("properties", {})) \
            .mode(self.pipeline_config["write_mode"]) \
            .save()

    def _write_file_target_date_partitioned(self, df, target_config: Dict[str, Any], target_type: str):
        prepared = self._prepare_data_for_date_partitioning(df)
        
        if target_type in ["s3", "storagegrid"]:
            path = f"s3a://{target_config['path'].lstrip('/')}/{self.pipeline_name}/"
            file_format = target_config.get("format", "parquet")
        else:
            path = f"{target_config['path'].rstrip('/')}/{self.pipeline_name}/"
            file_format = target_type

        partition_cols = [c for c in ["year", "month", "day"] if c in prepared.columns] or [self.pipeline_config["unique_identifier"]]

        writer = prepared.write.partitionBy(*partition_cols).mode(self.pipeline_config["write_mode"])
        if file_format == "parquet":
            writer = writer.option("parquet.int96RebaseMode", "LEGACY").option("parquet.datetimeRebaseMode", "LEGACY")
            writer.parquet(path)
        elif file_format == "csv":
            writer.option("header", "true").csv(path)
        elif file_format == "json":
            writer.json(path)
        else:
            raise ValueError(f"Unsupported target format: {file_format}")

    def write_output_partitioned(self, df):
        target_config = self._resolve_target_config()
        target_type = target_config.get("type", self.pipeline_config.get("target_type"))

        if target_type == "jdbc":
            self._write_jdbc_target_partitioned(df, target_config)
        else:
            self._write_file_target_date_partitioned(df, target_config, target_type)

    def _get_stage_log_schema(self):
        from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
        return StructType([
            StructField("run_id", StringType(), True),
            StructField("stage_name", StringType(), True),
            StructField("status", StringType(), True),
            StructField("records_processed", LongType(), True),
            StructField("error_message", StringType(), True),
            StructField("stage_timestamp", StringType(), True),
            StructField("stage_duration_seconds", DoubleType(), True)
        ])

    def _get_pipeline_status_schema(self):
        from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
        return StructType([
            StructField("pipeline_name", StringType(), True),
            StructField("run_id", StringType(), True),
            StructField("last_processed_id", LongType(), True),
            StructField("last_run_status", StringType(), True),
            StructField("records_processed", LongType(), True),
            StructField("error_message", StringType(), True),
            StructField("last_run_timestamp", StringType(), True),
            StructField("run_start_time", StringType(), True),
            StructField("run_end_time", StringType(), True),
            StructField("total_duration_seconds", DoubleType(), True),
            StructField("avg_records_per_second", DoubleType(), True)
        ])

    def _update_stage_status(self, stage_name: str, status: str, records_processed: int = 0, error_message: str = None, duration: float = 0.0):
        stage_data = {
            "run_id": self.run_id,
            "stage_name": stage_name,
            "status": status,
            "records_processed": records_processed,
            "error_message": error_message,
            "stage_timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "stage_duration_seconds": float(duration)
        }
        stage_df = self.spark.createDataFrame([stage_data], schema=self._get_stage_log_schema())
        stage_df.write.format("jdbc") \
            .option("url", self.config_connection["url"]) \
            .option("dbtable", "pipeline_stage_logs") \
            .options(**self.config_connection["properties"]) \
            .mode("append") \
            .save()

    def update_pipeline_status(self, status: str, records_processed: int, error_message: str = None):
        self.end_time = datetime.now()
        total_duration = (self.end_time - self.start_time).total_seconds() if self.start_time else 0.0
        avg_throughput = records_processed / total_duration if total_duration > 0 else 0.0

        status_data = {
            "pipeline_name": self.pipeline_name,
            "run_id": self.run_id,
            "last_processed_id": int(self.pipeline_config.get("new_max_id", 0)),
            "last_run_status": status,
            "records_processed": records_processed,
            "error_message": error_message,
            "last_run_timestamp": self.end_time.strftime("%Y-%m-%d %H:%M:%S"),
            "run_start_time": self.start_time.strftime("%Y-%m-%d %H:%M:%S") if self.start_time else None,
            "run_end_time": self.end_time.strftime("%Y-%m-%d %H:%M:%S"),
            "total_duration_seconds": float(total_duration),
            "avg_records_per_second": float(avg_throughput)
        }

        status_df = self.spark.createDataFrame([status_data], schema=self._get_pipeline_status_schema())
        status_df.write.format("jdbc") \
            .option("url", self.config_connection["url"]) \
            .option("dbtable", "pipeline_status") \
            .options(**self.config_connection["properties"]) \
            .mode("append") \
            .save()

    def check_for_duplicates(self) -> Dict[str, Any]:
        target_config = self._resolve_target_config()
        target_type = target_config.get("type", self.pipeline_config.get("target_type"))
        unique_id = self.pipeline_config["unique_identifier"]

        if target_type == "jdbc":
            table = target_config.get("table")
            df = self.spark.read.format("jdbc") \
                .option("url", target_config["url"]) \
                .option("dbtable", table) \
                .options(**target_config.get("properties", {})) \
                .load()
        else:
            if target_type in ["s3", "storagegrid"]:
                path = f"s3a://{target_config['path'].lstrip('/')}/{self.pipeline_name}/"
                file_format = target_config.get("format", "parquet")
            else:
                path = f"{target_config['path'].rstrip('/')}/{self.pipeline_name}/"
                file_format = target_type
            
            if file_format == "parquet":
                df = self.spark.read.parquet(path)
            elif file_format == "csv":
                df = self.spark.read.option("header", "true").csv(path)
            elif file_format == "json":
                df = self.spark.read.json(path)
            else:
                return {"error": f"Unsupported target format {file_format}"}

        # Use the deduplication engine for comprehensive analysis
        dedup_engine = DeduplicationEngine(self.spark)
        stats = dedup_engine.get_duplicate_statistics(df, unique_id)

        return {
            "total_records": stats.get("total_records", 0),
            "duplicate_groups": stats.get("duplicate_groups", 0),
            "total_duplicate_records": stats.get("total_duplicate_records", 0),
            "has_duplicates": stats.get("duplicate_groups", 0) > 0,
            "duplicate_percentage": stats.get("duplicate_percentage", 0),
            "duplicate_distribution": stats.get("duplicate_distribution", []),
            "sample_duplicate_groups": stats.get("sample_duplicate_groups", [])
        }


    def remove_duplicates_from_destination(self) -> bool:
        self.read_configuration()
        target_config = self._resolve_target_config()
        target_type = target_config.get("type", self.pipeline_config.get("target_type"))
        unique_id = self.pipeline_config["unique_identifier"]

        if target_type == "jdbc":
            table = target_config.get("table")
            df = self.spark.read.format("jdbc") \
                .option("url", target_config["url"]) \
                .option("dbtable", table) \
                .options(**target_config.get("properties", {})) \
                .load()
            if df.count() == 0:
                return True

            # Use optimized deduplication
            deduped_df = deduplicate_data(self.spark, df, self.pipeline_config, "keep_latest")

            deduped_df.write.format("jdbc") \
                .option("url", target_config["url"]) \
                .option("dbtable", table) \
                .options(**target_config.get("properties", {})) \
                .mode("overwrite") \
                .save()
            return True

        # File-based targets
        if target_type in ["s3", "storagegrid"]:
            path = f"s3a://{target_config['path'].lstrip('/')}/{self.pipeline_name}/"
            file_format = target_config.get("format", "parquet")
        else:
            path = f"{target_config['path'].rstrip('/')}/{self.pipeline_name}/"
            file_format = target_type

        if file_format == "parquet":
            df = self.spark.read.parquet(path)
        elif file_format == "csv":
            df = self.spark.read.option("header", "true").csv(path)
        elif file_format == "json":
            df = self.spark.read.json(path)
        else:
            raise ValueError(f"Unsupported target format: {file_format}")

        # Use optimized deduplication
        deduped_df = deduplicate_data(self.spark, df, self.pipeline_config, "keep_latest")
        self._write_file_target_date_partitioned(deduped_df, target_config, target_type)
        return True

    def validate_pipeline(self, quality_rules: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
        """
        Comprehensive validation of the entire pipeline including sources and destination.
        """
        try:
            self.read_configuration()

            # Read sources
            sources = self._read_multiple_sources()

            # Read destination for validation
            destination_df = None
            try:
                target_config = self._resolve_target_config()
                target_type = target_config.get("type", self.pipeline_config.get("target_type"))

                if target_type == "jdbc":
                    table = target_config.get("table")
                    destination_df = self.spark.read.format("jdbc") \
                        .option("url", target_config["url"]) \
                        .option("dbtable", table) \
                        .options(**target_config.get("properties", {})) \
                        .load()
                else:
                    if target_type in ["s3", "storagegrid"]:
                        path = f"s3a://{target_config['path'].lstrip('/')}/{self.pipeline_name}/"
                        file_format = target_config.get("format", "parquet")
                    else:
                        path = f"{target_config['path'].rstrip('/')}/{self.pipeline_name}/"
                        file_format = target_type
                    
                    if file_format == "parquet":
                        destination_df = self.spark.read.parquet(path)
                    elif file_format == "csv":
                        destination_df = self.spark.read.option("header", "true").csv(path)
                    elif file_format == "json":
                        destination_df = self.spark.read.json(path)
            except Exception as e:
                logger.warning(f"Could not read destination for validation: {e}")

            # Perform comprehensive validation
            validation_result = validate_pipeline_data(
                self.spark, sources, destination_df, self.pipeline_config,
                self._resolve_target_config(), quality_rules
            )

            self._write_validation_report(validation_result)
            return validation_result
        except Exception as e:
            logger.error(f"Pipeline validation failed: {e}")
            error_result = {
                "overall_status": "failed",
                "all_issues": [f"Validation error: {str(e)}"],
                "source_validation": {},
                "destination_validation": {},
                "cross_validation": {},
                "quality_validation": {}
            }
            self._write_validation_report(error_result)
            return error_result

    def analyze_missing_records(self, comparison_type: str = "bidirectional") -> Dict[str, Any]:
        """
        Analyze missing records between sources and destination.
        """
        self.read_configuration()

        # Read sources
        sources = self._read_multiple_sources()

        # Read destination
        destination_df = None
        try:
            target_config = self._resolve_target_config()
            target_type = target_config.get("type", self.pipeline_config.get("target_type"))

            if target_type == "jdbc":
                table = target_config.get("table")
                destination_df = self.spark.read.format("jdbc") \
                    .option("url", target_config["url"]) \
                    .option("dbtable", table) \
                    .options(**target_config.get("properties", {})) \
                    .load()
            else:
                if target_type in ["s3", "storagegrid"]:
                    path = f"s3a://{target_config['path'].lstrip('/')}/{self.pipeline_name}/"
                    file_format = target_config.get("format", "parquet")
                else:
                    path = f"{target_config['path'].rstrip('/')}/{self.pipeline_name}/"
                    file_format = target_type
                
                if file_format == "parquet":
                    destination_df = self.spark.read.parquet(path)
                elif file_format == "csv":
                    destination_df = self.spark.read.option("header", "true").csv(path)
                elif file_format == "json":
                    destination_df = self.spark.read.json(path)
        except Exception as e:
            logger.warning(f"Could not read destination for missing records analysis: {e}")

        # Analyze missing records
        return analyze_missing_records(self.spark, sources, destination_df, self.pipeline_config, comparison_type)

    def execute_pipeline(self) -> bool:
        self.start_time = datetime.now()
        self._update_stage_status("pipeline_start", "started")
        self.read_configuration()
        self._update_stage_status("config_loaded", "completed")

        # Validate pipeline if configured
        if self.pipeline_config.get("enable_validation", False):
            self._update_stage_status("validation_start", "started")
            quality_rules = self.pipeline_config.get("quality_rules")
            validation_result = self.validate_pipeline(quality_rules)
            if validation_result.get("overall_status") == "failed":
                self._update_stage_status("validation", "failed", error_message=f"Validation failed: {validation_result.get('all_issues', [])}")
                self.update_pipeline_status("validation_failed", 0, f"Validation failed: {validation_result.get('all_issues', [])}")
                return False
            self._update_stage_status("validation", "completed")

        self._update_stage_status("data_reading", "started")
        sources = self.read_data_sources_incremental()
        df = sources["merged"]
        record_count = df.count()
        self._update_stage_status("data_reading", "completed", record_count)

        if record_count > 0:
            self._update_stage_status("data_writing", "started")
            self.write_output_partitioned(df)
            self._update_stage_status("data_writing", "completed", record_count)
            # Deduplication is now handled by the optimized deduplication module
            if self.pipeline_config.get("enable_deduplication", True):
                self._update_stage_status("deduplication", "started")
                self.remove_duplicates_from_destination()
                self._update_stage_status("deduplication", "completed")
            self._update_stage_status("pipeline_complete", "completed", record_count)
            self.update_pipeline_status("completed", record_count)
            return True

        self._update_stage_status("pipeline_complete", "completed", 0, "No new data")
        self.update_pipeline_status("no_new_data", 0)
        return True

    def execute_pipeline_full(self) -> bool:
        """
        Execute pipeline with full analysis including missing records handling.
        """
        self.start_time = datetime.now()
        self.read_configuration()

        self._update_stage_status("data_reading", "started")
        sources = self.read_data_sources_incremental()
        df = sources["merged"]
        record_count = df.count()
        self._update_stage_status("data_reading", "completed", record_count)

        self._update_stage_status("data_writing", "started")
        if record_count > 0:
            self.write_output_partitioned(df)
            self._update_stage_status("data_writing", "completed", record_count)
        else:
            self._update_stage_status("data_writing", "completed", 0, "No new data")

        # Analyze and handle missing records after write
        dedup_run = False
        try:
            missing_result = self.analyze_missing_records("bidirectional")
            print(f"Missing records analysis for {self.pipeline_name}:")
            print(json.dumps({
                "missing_in_destination": missing_result.get("missing_in_destination", 0),
                "missing_in_sources": missing_result.get("missing_in_sources", 0),
                "comparison_type": missing_result.get("comparison_type")
            }, indent=2))

            handle_action = self.pipeline_config.get("handle_missing_action")
            if handle_action:
                from missing_records import handle_missing_records
                handle_result = handle_missing_records(self.spark, missing_result, self.pipeline_config, self._resolve_target_config(), handle_action)
                print(f"Missing records handling result: {json.dumps(handle_result, indent=2)}")

            if self.pipeline_config.get("enable_deduplication", True):
                print(f"Running deduplication after missing records handling for {self.pipeline_name}...")
                self._update_stage_status("deduplication", "started")
                self.remove_duplicates_from_destination()
                self._update_stage_status("deduplication", "completed", record_count)
                dedup_run = True
        except Exception as e:
            print(f"Warning: Could not analyze/handle missing records: {e}")
            logger.warning(f"Missing records analysis failed for {self.pipeline_name}: {e}")

        # Run deduplication if enabled and not already executed
        if self.pipeline_config.get("enable_deduplication", True) and not dedup_run:
            self._update_stage_status("deduplication", "started")
            self.remove_duplicates_from_destination()
            self._update_stage_status("deduplication", "completed", record_count)

        # Validate pipeline after full processing
        if self.pipeline_config.get("validate_after_run", True):
            validation_result = self.validate_pipeline()
            print(f"Final validation result for {self.pipeline_name} (full run):")
            print(json.dumps(validation_result, indent=2))
            if validation_result.get("overall_status") == "failed":
                print("Pipeline validation failed after full run. Check logs.")
                self.update_pipeline_status("validation_failed", record_count, f"Validation failed: {validation_result.get('all_issues', [])}")
                return False

        if record_count > 0:
            self.update_pipeline_status("completed", record_count)
        else:
            self.update_pipeline_status("no_new_data", 0)

        return True
