"""
Deduplication module for data copy engine.
High-performance deduplication with multiple strategies and optimizations.
"""

#from typing import Dict, List, Any, Optional, Callable
from typing import Dict, List, Any, Optional, Callable, Tuple
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import col, row_number, desc, count, sum as spark_sum, when, lit
from pyspark.sql.types import StructType
import logging

logger = logging.getLogger(__name__)


class DeduplicationEngine:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def deduplicate_dataframe(self, df: DataFrame, config: Dict[str, Any],
                            strategy: str = "keep_latest", partition_cols: Optional[List[str]] = None) -> DataFrame:
        """
        Deduplicate a dataframe using the specified strategy.

        Args:
            df: Input dataframe
            config: Pipeline configuration
            strategy: Deduplication strategy ("keep_latest", "keep_oldest", "keep_first", "keep_last", "custom")
            partition_cols: Columns to partition by for window functions (defaults to unique_id)
        """
        if df.count() == 0:
            return df

        unique_id = config["unique_identifier"]
        partition_cols = partition_cols or [unique_id]

        try:
            if strategy == "keep_latest":
                return self._deduplicate_keep_latest(df, unique_id, partition_cols, config)
            elif strategy == "keep_oldest":
                return self._deduplicate_keep_oldest(df, unique_id, partition_cols, config)
            elif strategy == "keep_first":
                return self._deduplicate_keep_first(df, unique_id, partition_cols)
            elif strategy == "keep_last":
                return self._deduplicate_keep_last(df, unique_id, partition_cols)
            elif strategy == "custom":
                custom_func = config.get("custom_dedup_function")
                if custom_func and callable(custom_func):
                    return custom_func(df, config)
                else:
                    raise ValueError("Custom deduplication strategy requires 'custom_dedup_function' in config")
            else:
                raise ValueError(f"Unsupported deduplication strategy: {strategy}")

        except Exception as e:
            logger.error(f"Error in deduplication: {e}")
            raise

    def _deduplicate_keep_latest(self, df: DataFrame, unique_id: str, partition_cols: List[str],
                               config: Dict[str, Any]) -> DataFrame:
        """
        Keep the latest record based on date column or unique_id.
        """
        order_col = config.get("date_column", unique_id)

        # Use window function for efficient partitioning
        window_spec = Window.partitionBy(*partition_cols).orderBy(desc(order_col))

        # Add row number
        df_with_rn = df.withColumn("row_number", row_number().over(window_spec))

        # Keep only the first row (latest) in each partition
        deduped = df_with_rn.filter(col("row_number") == 1).drop("row_number")

        return deduped

    def _deduplicate_keep_oldest(self, df: DataFrame, unique_id: str, partition_cols: List[str],
                               config: Dict[str, Any]) -> DataFrame:
        """
        Keep the oldest record based on date column or unique_id.
        """
        order_col = config.get("date_column", unique_id)

        window_spec = Window.partitionBy(*partition_cols).orderBy(order_col)

        df_with_rn = df.withColumn("row_number", row_number().over(window_spec))
        deduped = df_with_rn.filter(col("row_number") == 1).drop("row_number")

        return deduped

    def _deduplicate_keep_first(self, df: DataFrame, unique_id: str, partition_cols: List[str]) -> DataFrame:
        """
        Keep the first record encountered (based on natural ordering).
        """
        window_spec = Window.partitionBy(*partition_cols).orderBy(unique_id)

        df_with_rn = df.withColumn("row_number", row_number().over(window_spec))
        deduped = df_with_rn.filter(col("row_number") == 1).drop("row_number")

        return deduped

    def _deduplicate_keep_last(self, df: DataFrame, unique_id: str, partition_cols: List[str]) -> DataFrame:
        """
        Keep the last record encountered (based on natural ordering).
        """
        window_spec = Window.partitionBy(*partition_cols).orderBy(desc(unique_id))

        df_with_rn = df.withColumn("row_number", row_number().over(window_spec))
        deduped = df_with_rn.filter(col("row_number") == 1).drop("row_number")

        return deduped

    def deduplicate_across_sources(self, sources: Dict[str, DataFrame], config: Dict[str, Any],
                                 strategy: str = "keep_latest") -> DataFrame:
        """
        Deduplicate across multiple source dataframes.
        """
        if not sources:
            return self.spark.createDataFrame([], schema=StructType([]))

        if len(sources) == 1:
            return list(sources.values())[0]

        # Union all sources
        combined_df = None
        for df in sources.values():
            if combined_df is None:
                combined_df = df
            else:
                combined_df = combined_df.union(df)

        # Deduplicate the combined dataframe
        return self.deduplicate_dataframe(combined_df, config, strategy)

    def get_duplicate_statistics(self, df: DataFrame, unique_id: str) -> Dict[str, Any]:
        """
        Get comprehensive statistics about duplicates in the dataframe.
        """
        try:
            # Cache for performance
            df.cache()

            total_records = df.count()

            # Group by unique_id and count occurrences
            duplicate_stats = df.groupBy(unique_id).count()

            # Get duplicate groups (count > 1)
            duplicate_groups = duplicate_stats.filter(col("count") > 1)
            duplicate_groups.cache()

            num_duplicate_groups = duplicate_groups.count()
            total_duplicate_records = duplicate_groups.agg(spark_sum("count")).first()[0] or 0
            unique_records = duplicate_stats.filter(col("count") == 1).count()

            # Get distribution of duplicate counts
            duplicate_distribution = duplicate_groups.groupBy("count").count().orderBy("count")

            # Sample some duplicate groups
            sample_duplicates = duplicate_groups.limit(5).collect()

            # Uncache
            df.unpersist()
            duplicate_groups.unpersist()

            return {
                "total_records": total_records,
                "unique_records": unique_records,
                "duplicate_groups": num_duplicate_groups,
                "total_duplicate_records": int(total_duplicate_records),
                "duplicate_percentage": (total_duplicate_records / total_records * 100) if total_records > 0 else 0,
                "duplicate_distribution": duplicate_distribution.collect(),
                "sample_duplicate_groups": [{"id": row[unique_id], "count": row["count"]} for row in sample_duplicates]
            }

        except Exception as e:
            logger.error(f"Error getting duplicate statistics: {e}")
            return {"error": str(e)}

    def optimize_deduplication(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """
        Apply performance optimizations before deduplication.
        """
        try:
            # Repartition for better performance if needed
            current_partitions = df.rdd.getNumPartitions()
            optimal_partitions = min(max(current_partitions, 4), 200)  # Reasonable bounds

            if current_partitions != optimal_partitions:
                df = df.repartition(optimal_partitions)

            # Cache if the dataframe will be used multiple times
            df.cache()

            return df

        except Exception as e:
            logger.warning(f"Could not optimize deduplication: {e}")
            return df

    def deduplicate_with_validation(self, df: DataFrame, config: Dict[str, Any],
                                  strategy: str = "keep_latest") -> Tuple[DataFrame, Dict[str, Any]]:
        """
        Deduplicate with before/after validation and statistics.
        """
        # Get statistics before deduplication
        before_stats = self.get_duplicate_statistics(df, config["unique_identifier"])

        # Optimize and deduplicate
        optimized_df = self.optimize_deduplication(df, config)
        deduped_df = self.deduplicate_dataframe(optimized_df, config, strategy)

        # Get statistics after deduplication
        after_stats = self.get_duplicate_statistics(deduped_df, config["unique_identifier"])

        # Validation
        validation = {
            "deduplication_successful": after_stats.get("duplicate_groups", 0) == 0,
            "records_removed": before_stats.get("total_records", 0) - after_stats.get("total_records", 0),
            "before_stats": before_stats,
            "after_stats": after_stats
        }

        return deduped_df, validation


def deduplicate_data(spark: SparkSession, df: DataFrame, config: Dict[str, Any],
                    strategy: str = "keep_latest") -> DataFrame:
    """
    High-level function for deduplicating data.
    """
    engine = DeduplicationEngine(spark)
    return engine.deduplicate_dataframe(df, config, strategy)


def deduplicate_sources(spark: SparkSession, sources: Dict[str, DataFrame],
                       config: Dict[str, Any], strategy: str = "keep_latest") -> DataFrame:
    """
    High-level function for deduplicating across multiple sources.
    """
    engine = DeduplicationEngine(spark)
    return engine.deduplicate_across_sources(sources, config, strategy)


def get_deduplication_report(spark: SparkSession, df: DataFrame, config: Dict[str, Any]) -> str:
    """
    Generate a report on duplicate statistics.
    """
    engine = DeduplicationEngine(spark)
    stats = engine.get_duplicate_statistics(df, config["unique_identifier"])

    if "error" in stats:
        return f"Error generating deduplication report: {stats['error']}"

    report_lines = [
        "Deduplication Analysis Report",
        "=" * 40,
        f"Total Records: {stats.get('total_records', 0)}",
        f"Unique Records: {stats.get('unique_records', 0)}",
        f"Duplicate Groups: {stats.get('duplicate_groups', 0)}",
        f"Total Duplicate Records: {stats.get('total_duplicate_records', 0)}",
        f"Duplicate Percentage: {stats.get('duplicate_percentage', 0):.2f}%"
    ]

    if stats.get("sample_duplicate_groups"):
        report_lines.append("\nSample Duplicate Groups:")
        for group in stats["sample_duplicate_groups"][:3]:
            report_lines.append(f"  ID {group['id']}: {group['count']} duplicates")

    return "\n".join(report_lines)