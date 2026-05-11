"""
Validation module for data copy engine.
Provides comprehensive validation across all sources and destinations.
"""

from typing import Dict, List, Any, Optional
from datetime import datetime, timedelta
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, when, lit, sum as spark_sum
import logging

logger = logging.getLogger(__name__)


class DataValidator:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def validate_sources(self, sources: Dict[str, DataFrame], config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Validate all source dataframes for consistency and quality.
        """
        results = {
            "source_validation": {},
            "overall_status": "passed",
            "issues": []
        }

        unique_id = config["unique_identifier"]
        expected_columns = set(config.get("expected_columns", []))

        for source_name, df in sources.items():
            source_result = self._validate_single_source(df, source_name, unique_id, expected_columns)
            results["source_validation"][source_name] = source_result

            if source_result["status"] == "failed":
                results["overall_status"] = "failed"
                results["issues"].extend(source_result["issues"])

        return results

    def _validate_single_source(self, df: DataFrame, source_name: str, unique_id: str, expected_columns: set) -> Dict[str, Any]:
        """
        Validate a single source dataframe.
        """
        result = {
            "status": "passed",
            "record_count": 0,
            "issues": [],
            "schema_info": {}
        }

        try:
            # Check record count
            result["record_count"] = df.count()

            # Check for null unique IDs
            null_unique_count = df.filter(col(unique_id).isNull()).count()
            if null_unique_count > 0:
                result["issues"].append(f"Found {null_unique_count} records with null {unique_id}")
                result["status"] = "failed"

            # Check for duplicate unique IDs within source
            duplicate_count = df.groupBy(unique_id).count().filter(col("count") > 1).count()
            if duplicate_count > 0:
                result["issues"].append(f"Found {duplicate_count} duplicate {unique_id} groups within source")
                result["status"] = "failed"

            # Check schema
            actual_columns = set(df.columns)
            missing_columns = expected_columns - actual_columns
            extra_columns = actual_columns - expected_columns

            if missing_columns:
                result["issues"].append(f"Missing expected columns: {list(missing_columns)}")
                result["status"] = "failed"

            result["schema_info"] = {
                "actual_columns": list(actual_columns),
                "expected_columns": list(expected_columns),
                "missing_columns": list(missing_columns),
                "extra_columns": list(extra_columns)
            }

        except Exception as e:
            result["status"] = "failed"
            result["issues"].append(f"Validation error: {str(e)}")
            logger.error(f"Error validating source {source_name}: {e}")

        return result

    def validate_destination(self, df: DataFrame, config: Dict[str, Any], target_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Validate destination data and configuration.
        """
        result = {
            "status": "passed",
            "issues": [],
            "destination_info": {}
        }

        if df is None or df.count() == 0:
            result["destination_info"]["record_count"] = 0
            return result

        try:
            unique_id = config["unique_identifier"]
            
            # Filter to yesterday's data if date_column is configured
            date_column = config.get("date_column")
            if date_column and date_column in df.columns:
                yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
                df = df.filter(col(date_column) == yesterday)
            
            record_count = df.count()
            result["destination_info"]["record_count"] = record_count

            # Check for null unique IDs
            null_unique_count = df.filter(col(unique_id).isNull()).count()
            if null_unique_count > 0:
                result["issues"].append(f"Found {null_unique_count} records with null {unique_id} in destination")
                result["status"] = "failed"

            # Check for duplicates in destination
            duplicate_groups = df.groupBy(unique_id).count().filter(col("count") > 1).count()
            if duplicate_groups > 0:
                result["issues"].append(f"Found {duplicate_groups} duplicate {unique_id} groups in destination")
                result["status"] = "failed"

            # Validate target configuration
            target_validation = self._validate_target_config(target_config)
            if not target_validation["valid"]:
                result["issues"].extend(target_validation["issues"])
                result["status"] = "failed"

            result["destination_info"].update(target_validation)

        except Exception as e:
            result["status"] = "failed"
            result["issues"].append(f"Destination validation error: {str(e)}")
            logger.error(f"Error validating destination: {e}")

        return result

    def _validate_target_config(self, target_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Validate target configuration.
        """
        result = {"valid": True, "issues": []}

        required_fields = ["type"]
        if target_config.get("type") == "jdbc":
            required_fields.extend(["url", "table"])
        elif target_config.get("type") in ["parquet", "csv", "json"]:
            required_fields.append("path")

        for field in required_fields:
            if field not in target_config:
                result["issues"].append(f"Missing required target config field: {field}")
                result["valid"] = False

        return result

    def cross_validate_sources_and_destination(self, sources: Dict[str, DataFrame], destination_df: Optional[DataFrame],
                                             config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Cross-validate sources against destination for data consistency.
        """
        result = {
            "status": "passed",
            "issues": [],
            "cross_validation": {}
        }

        if not sources or destination_df is None:
            return result

        try:
            unique_id = config["unique_identifier"]

            # Combine all sources
            combined_sources = None
            for df in sources.values():
                if combined_sources is None:
                    combined_sources = df.select(unique_id)
                else:
                    combined_sources = combined_sources.union(df.select(unique_id))

            # Remove duplicates from combined sources
            unique_source_ids = combined_sources.dropDuplicates([unique_id])

            # Get destination IDs
            dest_ids = destination_df.select(unique_id).dropDuplicates([unique_id])

            # Find missing records (in sources but not in destination)
            missing_in_dest = unique_source_ids.join(dest_ids, on=unique_id, how="left_anti")
            missing_count = missing_in_dest.count()

            # Find extra records (in destination but not in sources - for this batch)
            extra_in_dest = dest_ids.join(unique_source_ids, on=unique_id, how="left_anti")
            extra_count = extra_in_dest.count()

            result["cross_validation"] = {
                "source_unique_records": unique_source_ids.count(),
                "destination_unique_records": dest_ids.count(),
                "missing_in_destination": missing_count,
                "extra_in_destination": extra_count
            }

            if missing_count > 0:
                result["issues"].append(f"{missing_count} records from sources are missing in destination")
                result["status"] = "warning"

            if extra_count > 0:
                result["issues"].append(f"{extra_count} records in destination not found in current sources")
                # This might be normal for incremental loads

        except Exception as e:
            result["status"] = "failed"
            result["issues"].append(f"Cross-validation error: {str(e)}")
            logger.error(f"Error in cross-validation: {e}")

        return result

    def validate_data_quality(self, df: DataFrame, quality_rules: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Apply custom data quality rules.
        """
        result = {
            "status": "passed",
            "issues": [],
            "quality_checks": []
        }

        for rule in quality_rules:
            try:
                check_result = self._apply_quality_rule(df, rule)
                result["quality_checks"].append(check_result)

                if not check_result["passed"]:
                    result["issues"].append(check_result["message"])
                    result["status"] = "failed"

            except Exception as e:
                result["issues"].append(f"Error applying quality rule {rule.get('name', 'unknown')}: {str(e)}")
                result["status"] = "failed"

        return result

    def _apply_quality_rule(self, df: DataFrame, rule: Dict[str, Any]) -> Dict[str, Any]:
        """
        Apply a single data quality rule.
        """
        rule_name = rule.get("name", "unnamed_rule")
        column = rule.get("column")
        rule_type = rule.get("type")

        if not column or column not in df.columns:
            return {"name": rule_name, "passed": False, "message": f"Column {column} not found"}

        if rule_type == "not_null":
            null_count = df.filter(col(column).isNull()).count()
            total_count = df.count()
            passed = null_count == 0
            message = f"Column {column}: {null_count}/{total_count} null values"
            return {"name": rule_name, "passed": passed, "message": message, "null_count": null_count}

        elif rule_type == "unique":
            distinct_count = df.select(column).dropDuplicates().count()
            total_count = df.count()
            passed = distinct_count == total_count
            message = f"Column {column}: {distinct_count}/{total_count} unique values"
            return {"name": rule_name, "passed": passed, "message": message}

        elif rule_type == "range":
            min_val = rule.get("min")
            max_val = rule.get("max")
            if min_val is not None and max_val is not None:
                out_of_range = df.filter((col(column) < min_val) | (col(column) > max_val)).count()
                passed = out_of_range == 0
                message = f"Column {column}: {out_of_range} values outside range [{min_val}, {max_val}]"
                return {"name": rule_name, "passed": passed, "message": message}

        return {"name": rule_name, "passed": False, "message": f"Unsupported rule type: {rule_type}"}


def validate_pipeline_data(spark: SparkSession, sources: Dict[str, DataFrame], destination_df: Optional[DataFrame],
                          config: Dict[str, Any], target_config: Dict[str, Any],
                          quality_rules: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """
    Comprehensive validation function for the entire pipeline.
    """
    validator = DataValidator(spark)

    # Validate sources
    source_validation = validator.validate_sources(sources, config)

    # Validate destination
    dest_validation = validator.validate_destination(destination_df or spark.createDataFrame([], schema="id int"), config, target_config)

    # Cross-validate
    cross_validation = validator.cross_validate_sources_and_destination(sources, destination_df, config)

    # Data quality checks
    quality_validation = {"status": "passed", "issues": [], "quality_checks": []}
    if quality_rules:
        # Apply to sources
        for source_name, df in sources.items():
            quality_result = validator.validate_data_quality(df, quality_rules)
            if quality_result["status"] == "failed":
                quality_validation["status"] = "failed"
                quality_validation["issues"].extend([f"{source_name}: {issue}" for issue in quality_result["issues"]])
            quality_validation["quality_checks"].extend(quality_result["quality_checks"])

    # Overall status
    overall_status = "passed"
    all_issues = []

    validations = [
        ("source", source_validation),
        ("destination", dest_validation),
        ("cross", cross_validation),
        ("quality", quality_validation)
    ]

    for name, validation in validations:
        status_key = "overall_status" if name == "source" else "status"
        if validation.get(status_key, "passed") in ["failed", "warning"]:
            if validation.get(status_key) == "failed":
                overall_status = "failed"
            elif overall_status == "passed":
                overall_status = "warning"
            all_issues.extend(validation.get("issues", []))

    return {
        "overall_status": overall_status,
        "source_validation": source_validation,
        "destination_validation": dest_validation,
        "cross_validation": cross_validation,
        "quality_validation": quality_validation,
        "all_issues": all_issues
    }