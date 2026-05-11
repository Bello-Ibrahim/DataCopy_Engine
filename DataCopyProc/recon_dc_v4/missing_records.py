"""
Missing Records module for data copy engine.
Efficiently identifies and handles missing records between sources and destinations.
"""

from typing import Dict, List, Any, Optional, Tuple
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, broadcast, year, month, dayofmonth, date_format
import logging

logger = logging.getLogger(__name__)


class MissingRecordsHandler:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def find_missing_records(self, sources: Dict[str, DataFrame], destination_df: Optional[DataFrame],
                           config: Dict[str, Any], comparison_type: str = "bidirectional") -> Dict[str, Any]:
        """
        Find missing records between sources and destination.

        Args:
            sources: Dictionary of source dataframes
            destination_df: Destination dataframe (can be None for new pipelines)
            config: Pipeline configuration
            comparison_type: "source_to_dest", "dest_to_source", or "bidirectional"

        Returns:
            Dictionary with missing records analysis
        """
        result = {
            "missing_in_destination": 0,
            "missing_in_sources": 0,
            "comparison_type": comparison_type
        }

        if not sources:
            return result

        try:
            unique_id = config["unique_identifier"]

            # Combine all sources efficiently
            combined_sources = self._combine_sources_efficiently(sources, unique_id)

            if destination_df is None or destination_df.count() == 0:
                # New destination - all source records are "missing" in destination
                result["missing_in_destination"] = combined_sources.count()
                return result

            # Get unique IDs from sources and destination
            source_ids = combined_sources.select(unique_id).dropDuplicates([unique_id])
            dest_ids = destination_df.select(unique_id).dropDuplicates([unique_id])

            # Cache for performance
            source_ids.cache()
            dest_ids.cache()

            if comparison_type in ["source_to_dest", "bidirectional"]:
                # Records in sources but not in destination
                missing_in_dest = source_ids.join(dest_ids, on=unique_id, how="left_anti")
                missing_full = combined_sources.join(missing_in_dest, on=unique_id, how="inner")
                result["missing_in_destination"] = missing_full.count()
                result["missing_records_destination"] = missing_full

            if comparison_type in ["dest_to_source", "bidirectional"]:
                # Records in destination but not in sources (for this batch)
                missing_in_sources = dest_ids.join(source_ids, on=unique_id, how="left_anti")
                missing_full_sources = destination_df.join(missing_in_sources, on=unique_id, how="inner")
                result["missing_in_sources"] = missing_full_sources.count()
                result["missing_records_sources"] = missing_full_sources

            # Uncache
            source_ids.unpersist()
            dest_ids.unpersist()

        except Exception as e:
            logger.error(f"Error finding missing records: {e}")
            result["error"] = str(e)

        return result

    def _combine_sources_efficiently(self, sources: Dict[str, DataFrame], unique_id: str) -> DataFrame:
        """
        Efficiently combine multiple source dataframes.
        """
        if len(sources) == 1:
            return list(sources.values())[0].select(unique_id)

        # Union all sources, selecting only unique_id
        combined = None
        for df in sources.values():
            source_ids = df.select(unique_id)
            if combined is None:
                combined = source_ids
            else:
                combined = combined.union(source_ids)

        return combined.dropDuplicates([unique_id])

    def get_missing_records_detailed(self, sources: Dict[str, DataFrame], destination_df: Optional[DataFrame],
                                   config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Get detailed information about missing records, including which source they're from.
        """
        result = {
            "missing_by_source": {},
            "total_missing": 0
        }

        if not sources or destination_df is None:
            return result

        try:
            unique_id = config["unique_identifier"]

            # Get destination IDs
            dest_ids = destination_df.select(unique_id).dropDuplicates([unique_id])
            dest_ids.cache()

            # Check each source
            for source_name, df in sources.items():
                source_ids = df.select(unique_id).dropDuplicates([unique_id])
                missing_in_dest = source_ids.join(broadcast(dest_ids), on=unique_id, how="left_anti")

                missing_count = missing_in_dest.count()
                result["missing_by_source"][source_name] = missing_count
                result["total_missing"] += missing_count

            dest_ids.unpersist()

        except Exception as e:
            logger.error(f"Error getting detailed missing records: {e}")
            result["error"] = str(e)

        return result

    def handle_missing_records(self, missing_analysis: Dict[str, Any], config: Dict[str, Any],
                             target_config: Dict[str, Any], action: str = "report") -> Dict[str, Any]:
        """
        Handle missing records based on specified action.

        Args:
            missing_analysis: Result from find_missing_records
            config: Pipeline configuration
            target_config: Target configuration
            action: "report", "insert", "update", "delete"
        """
        result = {
            "action": action,
            "handled_count": 0,
            "status": "success",
            "message": ""
        }

        try:
            if action == "report":
                result["message"] = f"Found {missing_analysis.get('missing_in_destination', 0)} missing records in destination"
                result["handled_count"] = missing_analysis.get('missing_in_destination', 0)

            elif action == "insert":
                missing_df = missing_analysis.get("missing_records_destination")
                if missing_df and missing_df.count() > 0:
                    target_type = target_config.get("type", config.get("target_type"))
                    
                    # Prepare data for partitioning if date column exists
                    date_column = config.get("date_column")
                    if date_column and date_column in missing_df.columns:
                        missing_df = missing_df.withColumn("year", year(col(date_column))) \
                            .withColumn("month", month(col(date_column))) \
                            .withColumn("day", dayofmonth(col(date_column))) \
                            .withColumn("date_str", date_format(col(date_column), "yyyy-MM-dd"))
                    
                    if target_type == "jdbc":
                        table = target_config.get("table")
                        missing_df.write.format("jdbc") \
                            .option("url", target_config["url"]) \
                            .option("dbtable", table) \
                            .options(**target_config.get("properties", {})) \
                            .mode("append") \
                            .save()
                        result["handled_count"] = missing_df.count()
                        result["message"] = f"Inserted {result['handled_count']} missing records into JDBC destination"
                    
                    elif target_type in ["parquet", "csv", "json", "s3", "storagegrid"]:
                        if target_type in ["s3", "storagegrid"]:
                            path = f"s3a://{target_config['path'].lstrip('/')}/{config['pipeline_name']}/"
                            file_format = target_config.get("format", "parquet")
                        else:
                            path = f"{target_config['path'].rstrip('/')}/{config['pipeline_name']}/"
                            file_format = target_type
                        
                        partition_cols = [c for c in ["year", "month", "day"] if c in missing_df.columns] or [config["unique_identifier"]]
                        
                        writer = missing_df.write.partitionBy(*partition_cols).mode("append")
                        if file_format == "parquet":
                            writer = writer.option("parquet.int96RebaseMode", "LEGACY").option("parquet.datetimeRebaseMode", "LEGACY")
                            writer.parquet(path)
                        elif file_format == "csv":
                            writer.option("header", "true").csv(path)
                        elif file_format == "json":
                            writer.json(path)
                        else:
                            result["message"] = f"Unsupported file format: {file_format}"
                            result["status"] = "error"
                            return result
                        
                        result["handled_count"] = missing_df.count()
                        result["message"] = f"Inserted {result['handled_count']} missing records into {target_type} destination"
                    
                    else:
                        result["message"] = f"Insert action not supported for target type: {target_type}"
                        result["status"] = "not_supported"
                else:
                    result["message"] = "No missing records to insert"

            elif action == "delete":
                missing_df = missing_analysis.get("missing_records_sources")
                if missing_df and missing_df.count() > 0:
                    result["message"] = f"Found {missing_df.count()} records in destination not in sources - delete not implemented"
                    result["status"] = "not_implemented"
                else:
                    result["message"] = "No records to delete"

            else:
                result["message"] = f"Unsupported action: {action}"
                result["status"] = "error"

        except Exception as e:
            result["status"] = "error"
            result["message"] = f"Error handling missing records: {str(e)}"
            logger.error(f"Error in handle_missing_records: {e}")

        return result

    def validate_incremental_consistency(self, sources: Dict[str, DataFrame], destination_df: DataFrame,
                                       config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Validate that incremental loading is working correctly by checking for gaps.
        """
        result = {
            "is_consistent": True,
            "gaps_found": 0,
            "issues": []
        }

        try:
            unique_id = config["unique_identifier"]
            current_max_id = config.get("current_max_id", 0)

            # Check if there are records in sources with IDs <= current_max_id
            # that are not in destination (would indicate missed records)
            for source_name, df in sources.items():
                old_records_in_source = df.filter(col(unique_id) <= current_max_id)
                if old_records_in_source.count() > 0:
                    # Check if these are in destination
                    dest_ids = destination_df.select(unique_id).filter(col(unique_id) <= current_max_id)
                    missing_old = old_records_in_source.join(dest_ids, on=unique_id, how="left_anti")

                    if missing_old.count() > 0:
                        result["is_consistent"] = False
                        result["gaps_found"] += missing_old.count()
                        result["issues"].append(f"Found {missing_old.count()} records from {source_name} with ID <= {current_max_id} missing from destination")

        except Exception as e:
            result["is_consistent"] = False
            result["issues"].append(f"Error validating incremental consistency: {str(e)}")
            logger.error(f"Error in validate_incremental_consistency: {e}")

        return result


def analyze_missing_records(spark: SparkSession, sources: Dict[str, DataFrame],
                           destination_df: Optional[DataFrame], config: Dict[str, Any],
                           comparison_type: str = "bidirectional") -> Dict[str, Any]:
    """
    High-level function to analyze missing records.
    """
    handler = MissingRecordsHandler(spark)
    return handler.find_missing_records(sources, destination_df, config, comparison_type)


def handle_missing_records(spark: SparkSession, missing_analysis: Dict[str, Any],
                          config: Dict[str, Any], target_config: Dict[str, Any], action: str = "report") -> Dict[str, Any]:
    """
    High-level function to handle missing records.
    """
    handler = MissingRecordsHandler(spark)
    return handler.handle_missing_records(missing_analysis, config, target_config, action)


def get_missing_records_report(spark: SparkSession, sources: Dict[str, DataFrame],
                              destination_df: Optional[DataFrame], config: Dict[str, Any]) -> str:
    """
    Generate a human-readable report of missing records analysis.
    """
    analysis = analyze_missing_records(spark, sources, destination_df, config)

    report_lines = [
        "Missing Records Analysis Report",
        "=" * 40,
        f"Comparison Type: {analysis.get('comparison_type', 'unknown')}",
        f"Records missing in destination: {analysis.get('missing_in_destination', 0)}",
        f"Records missing in sources: {analysis.get('missing_in_sources', 0)}"
    ]

    if analysis.get("error"):
        report_lines.append(f"Error: {analysis['error']}")

    return "\n".join(report_lines)