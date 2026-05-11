import json
import os
from typing import Any, Dict
from pyspark.sql import SparkSession


def build_config_connection(arg: str) -> Dict[str, Any]:
    if not arg:
        raise ValueError("Empty input")

    if isinstance(arg, str):
        try:
            parsed = json.loads(arg)
        except json.JSONDecodeError:
            return {"url": arg, "properties": {}}

        if not isinstance(parsed, dict):
            raise ValueError("Connection config must be a JSON object with 'url' and optional 'properties'")

        try:
            url = parsed["url"]
            properties = parsed.get("properties", {})
        except KeyError as e:
            raise ValueError(f"Invalid input format: {e}") from e

        if not isinstance(properties, dict):
            raise ValueError("Connection properties must be a JSON object")

        return {"url": url, "properties": properties}

    raise ValueError("Connection argument must be a string")
 


def resolve_credentials(config: Dict[str, Any]) -> Dict[str, Any]:
    resolved = config.copy()

    if "properties" in resolved and isinstance(resolved["properties"], dict):
        resolved_properties = resolved["properties"].copy()
        for key in ["user", "password"]:
            value = resolved_properties.get(key)
            if isinstance(value, str) and value.startswith("${") and value.endswith("}"):
                env_var = value[2:-1]
                resolved_properties[key] = os.environ.get(env_var, value)
        resolved["properties"] = resolved_properties

    if resolved.get("type") in ["s3", "storagegrid"]:
        for key in ["access_key", "secret_key"]:
            value = resolved.get(key)
            if isinstance(value, str) and value.startswith("${") and value.endswith("}"):
                env_var = value[2:-1]
                resolved[key] = os.environ.get(env_var, value)

    return resolved


def load_pipeline_config(spark: SparkSession, config_connection: Dict[str, Any], pipeline_name: str) -> Dict[str, Any]:
    query = f"""
        SELECT
            pipeline_id,
            pipeline_name,
            source_type,
            source_config,
            target_type,
            target_config,
            source_query,
            unique_identifier,
            max_records_per_run,
            join_type,
            merge_conditions,
            write_mode,
            is_active,
            date_column
        FROM pipeline_config
        WHERE pipeline_name = '{pipeline_name}' AND is_active = 1
    """

    print(f"Executing query: {query}")
    print(f"Connection URL: {config_connection['url']}")
    print(f"Connection properties: {config_connection['properties']}")

    try:
        pipeline_df = spark.read.format("jdbc") \
            .option("url", config_connection["url"]) \
            .option("query", query) \
            .options(**config_connection["properties"]) \
            .load()

        if pipeline_df.count() == 0:
            print(f"WARNING: No active pipeline found with name '{pipeline_name}'")
            return None

        pipeline_df.cache()
        row = pipeline_df.first()
        if row is None:
            raise ValueError(f"No pipeline configuration found for '{pipeline_name}'")

        config = {
            "pipeline_id": row["pipeline_id"],
            "pipeline_name": row["pipeline_name"],
            "source_type": row["source_type"],
            "source_config": row["source_config"],
            "target_type": row["target_type"],
            "target_config": row["target_config"],
            "source_query": row["source_query"],
            "unique_identifier": row["unique_identifier"],
            "max_records_per_run": row["max_records_per_run"],
            "join_type": row["join_type"],
            "merge_conditions": json.loads(row["merge_conditions"]) if row["merge_conditions"] else [],
            "write_mode": row["write_mode"],
            "is_active": row["is_active"],
            "date_column": row["date_column"]
        }

        for key in ["source_config", "target_config"]:
            if isinstance(config.get(key), str):
                try:
                    config[key] = json.loads(config[key])
                except json.JSONDecodeError:
                    pass

    except Exception as e:
        print(f"Error loading pipeline config: {str(e)}")
        raise

    status_query = f"""
        SELECT TOP 1
            last_processed_id,
            last_run_status,
            records_processed,
            last_run_timestamp,
            total_duration_seconds,
            avg_records_per_second
        FROM pipeline_status
        WHERE pipeline_name = '{pipeline_name}' AND last_run_status = 'completed'
        ORDER BY last_run_timestamp DESC
    """

    try:
        status_df = spark.read.format("jdbc") \
            .option("url", config_connection["url"]) \
            .option("query", status_query) \
            .options(**config_connection["properties"]) \
            .load()

        if status_df.count() > 0:
            status_row = status_df.first()
            config["current_max_id"] = int(status_row["last_processed_id"] or 0)
            config["last_duration"] = float(status_row["total_duration_seconds"] or 0.0)
            config["last_throughput"] = float(status_row["avg_records_per_second"] or 0.0)
        else:
            config["current_max_id"] = 0
            config["last_duration"] = 0.0
            config["last_throughput"] = 0.0

    except Exception as e:
        print(f"Warning: could not load pipeline status: {str(e)}")
        config["current_max_id"] = 0
        config["last_duration"] = 0.0
        config["last_throughput"] = 0.0

    return config
