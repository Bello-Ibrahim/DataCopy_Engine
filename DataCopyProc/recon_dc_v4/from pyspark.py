from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, current_timestamp, year, month, dayofmonth, format_string
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
import logging
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import pandas as pd

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DataReconciliationProcessor:
    """
    PySpark processor for reconciling data between MSSQL Server and Storage Grid (S3)
    Writes missing records directly to: output_path/year={year}/month={month:02d}/day={day:02d}/*.parquet
    """
    
    def __init__(self, 
                 mssql_server: str,
                 mssql_database: str,
                 mssql_username: str,
                 mssql_password: str,
                 output_path: str,
                 start_date: str,
                 end_date: str):
        """
        Initialize the reconciliation processor.
        
        Args:
            mssql_server: MSSQL server hostname or IP
            mssql_database: Database name
            mssql_username: MSSQL username
            mssql_password: MSSQL password
            output_path: Base output path (e.g., "s3a://bigdataarchive/iswdatalake_new/switch_data_92")
            start_date: Start date in 'YYYY-MM-DD' format
            end_date: End date in 'YYYY-MM-DD' format
        """
        self.mssql_server = mssql_server
        self.mssql_database = mssql_database
        self.mssql_username = mssql_username
        self.mssql_password = mssql_password
        self.output_path = output_path.rstrip('/')
        self.start_date = datetime.strptime(start_date, '%Y-%m-%d')
        self.end_date = datetime.strptime(end_date, '%Y-%m-%d')
        
        # Initialize Spark session with S3 configurations
        self.spark = self._create_spark_session()
        
    def _create_spark_session(self, aws_access_key=None, aws_secret_key=None):
        """Create optimized Spark session for enterprise workloads with legacy date and S3 support"""
        aws_access_key = '4W6NJ87Z35CY0NYJIU8I'
        aws_secret_key = 'K228nwryXezufydFS70PRgBZd52HNblDiRlVsnxC'
        s3_endpoint_url = 'https://s3-storagegrid.isw.la'
        # Start building the Spark session
        spark_builder = SparkSession.builder \
            .appName(f"DataReconciliation_93_s3") \
            .config("spark.sql.adaptive.enabled", "true") \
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
            .config("spark.sql.legacy.parquet.datetimeRebaseModeInRead", "LEGACY") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true") \
            .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
            .config("spark.hadoop.fs.s3a.endpoint", "https://s3-storagegrid.isw.la")
        
        # Add AWS credentials if provided
        if aws_access_key and aws_secret_key:
            spark_builder = spark_builder \
                .config("spark.hadoop.fs.s3a.access.key", aws_access_key) \
                .config("spark.hadoop.fs.s3a.secret.key", aws_secret_key)
        
        # Create the session
        spark = spark_builder.getOrCreate()
        
        # Override specific configurations after session creation
        spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        spark.conf.set("spark.sql.legacy.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        
        # Alternative way to set Hadoop configurations if needed
        # These should already be set via the configs above, but here's the alternative:
        spark._jsc.hadoopConfiguration().set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        spark._jsc.hadoopConfiguration().set("fs.s3a.path.style.access", "true")
        spark._jsc.hadoopConfiguration().set("fs.s3a.endpoint", "https://s3-storagegrid.isw.la")
        
        if aws_access_key and aws_secret_key:
            spark._jsc.hadoopConfiguration().set("fs.s3a.access.key", aws_access_key)
            spark._jsc.hadoopConfiguration().set("fs.s3a.secret.key", aws_secret_key)
        
        return spark
    
    def _get_mssql_connection_properties(self) -> dict:
        """Get MSSQL connection properties"""
        return {
            "user": self.mssql_username,
            "password": self.mssql_password,
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
        }
    
    def _get_mssql_jdbc_url(self) -> str:
        """Get MSSQL JDBC URL"""
        return f"jdbc:sqlserver://{self.mssql_server};databaseName={self.mssql_database};encrypt=true;trustServerCertificate=true"
    
    def read_mssql_data(self, table_name: str, datetime_col: str, year_month: str) -> DataFrame:
        """
        Read complete data from MSSQL table for a specific month.
        Reads ALL columns from the table.
        
        Args:
            table_name: Name of the table in MSSQL (e.g., data_202404)
            datetime_col: Column name for datetime requirement
            year_month: Year month in 'YYYYMM' format
            
        Returns:
            Spark DataFrame with complete data (ALL columns)
        """
        year_val = year_month[:4]
        month_val = year_month[4:]
        
        # Create date range for the month
        start_of_month = f"{year_val}-{month_val}-01"
        end_of_month = (datetime.strptime(start_of_month, '%Y-%m-%d') + relativedelta(months=1) - timedelta(days=1)).strftime('%Y-%m-%d')
        
        # Read ALL columns from the table
        query = f"""
        (SELECT *
        FROM {table_name}
        WHERE {datetime_col} >= '{start_of_month}'
          AND {datetime_col} <= '{end_of_month} 23:59:59'
        ) as m
        """
        
        logger.info(f"Reading ALL columns from MSSQL table {table_name} for {year_month}")
        
        try:
            df = self.spark.read \
                .format("jdbc") \
                .option("url", self._get_mssql_jdbc_url()) \
                .option("dbtable", query) \
                .option("fetchsize", "10000") \
                .option("partitionColumn", "tran_nr") \
                .option("lowerBound", "1") \
                .option("upperBound", "10000000") \
                .option("numPartitions", "20") \
                .options(**self._get_mssql_connection_properties()) \
                .load()
            
            record_count = df.count()
            column_count = len(df.columns)
            logger.info(f"Loaded {record_count:,} records with {column_count} columns from MSSQL for {year_month}")
            logger.info(f"Columns: {df.columns}")
            return df
            
        except Exception as e:
            logger.error(f"Error reading from MSSQL: {e}")
            raise
    
    def read_storage_grid_data(self, year_month: str) -> DataFrame:
        """
        Read existing data from S3 storage grid.
        Reads directly from: output_path/year={year}/month={month:02d}/
        
        Args:
            year_month: Year month in 'YYYYMM' format
            
        Returns:
            Spark DataFrame with existing data
        """
        year_val = year_month[:4]
        month_val = int(year_month[4:])  # Convert to int to remove leading zero
        month_padded = f"{month_val:02d}"  # Pad to 2 digits (01, 02, 03, etc.)
        
        # Construct S3 path with partition pattern - direct path without extra folders
        s3_path = f"{self.output_path}/year={year_val}/month={month_padded}"
        
        logger.info(f"Reading existing data from S3: {s3_path}")
        
        try:
            # Read all parquet files for the entire month (all days)
            df = self.spark.read.parquet(s3_path)
            record_count = df.count()
            logger.info(f"Loaded {record_count:,} records from S3 for {year_month}")
            return df
            
        except Exception as e:
            # If path doesn't exist or is empty, return empty DataFrame
            logger.warning(f"No existing data found at {s3_path}: {e}")
            # Return empty DataFrame - schema will be inferred from MSSQL data later
            return self.spark.createDataFrame([], StructType([]))
    
    def find_missing_records(self, mssql_df: DataFrame, storage_df: DataFrame) -> DataFrame:
        """
        Find records that exist in MSSQL but are missing in storage grid.
        Preserves ALL columns from MSSQL.
        
        Args:
            mssql_df: Complete data from MSSQL (ALL columns)
            storage_df: Existing data from storage grid
            
        Returns:
            DataFrame with missing records (ALL columns from MSSQL)
        """
        # Check if storage_df is empty by checking its count
        storage_count = storage_df.count()
        
        if storage_count == 0:
            # If storage is empty, all MSSQL records are missing
            logger.info("Storage grid is empty, all MSSQL records are considered missing")
            missing_records = mssql_df
        else:
            # Get just the tran_nr column from storage for the join
            storage_tran_nrs = storage_df.select("tran_nr").distinct()
            
            # Perform anti-join to find missing records
            # This preserves ALL columns from mssql_df
            missing_records = mssql_df.join(
                storage_tran_nrs,
                on="tran_nr",
                how="left_anti"
            )
        
        missing_count = missing_records.count()
        logger.info(f"Found {missing_count:,} missing records")
        
        if missing_count > 0:
            # Add metadata columns for tracking (without losing original columns)
            missing_records = missing_records \
                .withColumn("reconciliation_status", lit("MISSING")) \
                .withColumn("reconciliation_date", current_timestamp()) \
                .withColumn("source", lit("MSSQL"))
            
            # Log the columns being preserved
            logger.info(f"Preserving ALL {len(missing_records.columns)} columns from MSSQL")
            logger.info(f"Columns being written: {missing_records.columns}")
            
            # Show sample of missing records
            logger.info("Sample of missing tran_nr (first 10):")
            missing_records.select("tran_nr", "datetime_req").show(10, truncate=False)
        
        return missing_records
    
    def write_missing_records_to_s3(self, missing_records: DataFrame, year_month: str) -> None:
        """
        Write missing records directly to output_path/year={year}/month={month:02d}/day={day:02d}/*.parquet
        No extra folders added - writes directly to the partition structure.
        
        Args:
            missing_records: DataFrame containing missing records (ALL columns)
            year_month: Year month in 'YYYYMM' format
        """
        # Check if DataFrame is empty by checking count
        missing_count = missing_records.count()
        
        if missing_count == 0:
            logger.info(f"No missing records to write for {year_month}")
            return
        
        # Add partition columns based on datetime_req
        # IMPORTANT: We preserve ALL original columns and just ADD partition columns
        if "datetime_req" in missing_records.columns:
            # Add year, month, day columns with proper formatting
            # These are ADDED to the existing columns, not replacing them
            missing_records_with_partitions = missing_records \
                .withColumn("year", year(col("datetime_req"))) \
                .withColumn("month_raw", month(col("datetime_req"))) \
                .withColumn("day_raw", dayofmonth(col("datetime_req"))) \
                .withColumn("month", format_string("%02d", col("month_raw"))) \
                .withColumn("day", format_string("%02d", col("day_raw"))) \
                .drop("month_raw", "day_raw")
            
            logger.info("Partitioning by year, month (padded), day (padded)")
        else:
            # If datetime_req doesn't exist, use the month's default
            year_val = year_month[:4]
            month_val = int(year_month[4:])
            logger.warning("datetime_req column not found, using month-level partitioning")
            missing_records_with_partitions = missing_records \
                .withColumn("year", lit(int(year_val))) \
                .withColumn("month", lit(f"{month_val:02d}")) \
                .withColumn("day", lit("01"))
        
        # Write directly to output_path - no extra folders added
        # The partitionBy will create the year=, month=, day= folders directly under output_path
        logger.info(f"Writing {missing_count:,} missing records to {self.output_path}")
        logger.info(f"Total columns being written: {len(missing_records_with_partitions.columns)}")
        logger.info(f"Output structure: {self.output_path}/year=YYYY/month=MM/day=DD/*.parquet")
        
        # Write with partitionBy for year, month, day
        # This creates the exact structure: output_path/year={}/month={}/day={}/*.parquet
        missing_records_with_partitions.write \
            .mode("append") \
            .partitionBy("year", "month", "day") \
            .option("compression", "snappy") \
            .parquet(self.output_path)
        
        logger.info(f"Successfully wrote {missing_count:,} missing records with all columns to S3")
        
        # Also write a summary file for auditing (only key columns for summary)
        self._write_summary_to_s3(missing_records, year_month)
    
    def _write_summary_to_s3(self, missing_records: DataFrame, year_month: str) -> None:
        """Write a summary of missing records to S3 for auditing"""
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        year_val = year_month[:4]
        month_val = int(year_month[4:])
        month_padded = f"{month_val:02d}"
        
        # Summary path - also directly under output_path
        summary_path = f"{self.output_path}/reconciliation_summaries/year={year_val}/month={month_padded}"
        
        # For summary, we only need key columns (not all columns)
        summary_data = missing_records.select(
            "tran_nr",
            "datetime_req",
            "reconciliation_status",
            "reconciliation_date"
        )
        
        # Add partition columns for summary with proper padding
        summary_data = summary_data \
            .withColumn("year", lit(int(year_val))) \
            .withColumn("month", lit(month_padded)) \
            .withColumn("summary_timestamp", lit(timestamp))
        
        # Write summary
        summary_data.write \
            .mode("append") \
            .partitionBy("year", "month") \
            .option("compression", "snappy") \
            .parquet(f"{summary_path}/summary_{timestamp}")
        
        # Also save as CSV for easy viewing
        csv_path = f"{summary_path}/summary_{timestamp}.csv"
        summary_data.coalesce(1).write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(csv_path)
        
        logger.info(f"Summary written to {summary_path}")
    
    def process_month(self, year_month: str, table_name: str, datetime_col: str) -> dict:
        """
        Process a single month's data reconciliation.
        
        Args:
            year_month: Year month in 'YYYYMM' format
            table_name: Name of the table in MSSQL
            datetime_col: Column name for datetime requirement
            
        Returns:
            Dictionary with processing statistics
        """
        logger.info(f"=" * 80)
        logger.info(f"Processing {year_month} - Table: {table_name}")
        logger.info(f"=" * 80)
        
        try:
            # Read ALL data from MSSQL (all columns)
            mssql_df = self.read_mssql_data(table_name, datetime_col, year_month)
            
            # Check if mssql_df is empty using count()
            mssql_count = mssql_df.count()
            if mssql_count == 0:
                logger.warning(f"No data found in MSSQL for {year_month}")
                return {"status": "no_source_data", "missing_count": 0, "year_month": year_month}
            
            # Read existing data from S3
            storage_df = self.read_storage_grid_data(year_month)
            
            # Find missing records (preserves all columns)
            missing_records = self.find_missing_records(mssql_df, storage_df)
            missing_count = missing_records.count()
            
            # Write missing records to S3 (writes all columns)
            if missing_count > 0:
                self.write_missing_records_to_s3(missing_records, year_month)
            
            storage_count = storage_df.count() if storage_df.count() is not None else 0
            
            return {
                "status": "success",
                "year_month": year_month,
                "total_mssql_records": mssql_count,
                "total_storage_records": storage_count,
                "missing_count": missing_count,
                "completeness_pct": ((storage_count + missing_count) / mssql_count * 100) if mssql_count > 0 else 100
            }
            
        except Exception as e:
            logger.error(f"Error processing {year_month}: {e}")
            import traceback
            traceback.print_exc()
            return {
                "status": "error",
                "year_month": year_month,
                "error": str(e),
                "missing_count": 0
            }
    
    def generate_date_range(self) -> list:
        """Generate list of year-month combinations between start and end dates"""
        date_range = []
        current_date = self.start_date.replace(day=1)
        
        while current_date <= self.end_date:
            year_month = current_date.strftime('%Y%m')
            date_range.append(year_month)
            current_date += relativedelta(months=1)
        
        logger.info(f"Generated {len(date_range)} months to process: {date_range}")
        return date_range
    
    def run_reconciliation(self, 
                          table_name_prefix: str = "data", 
                          datetime_col: str = "datetime_req") -> pd.DataFrame:
        """
        Run the complete reconciliation process.
        
        Args:
            table_name_prefix: Prefix for table names (e.g., "data" for tables like data_202404)
            datetime_col: Column name for datetime requirement
            
        Returns:
            DataFrame with reconciliation summary
        """
        logger.info(f"Starting data reconciliation from {self.start_date.date()} to {self.end_date.date()}")
        logger.info(f"Output path: {self.output_path}")
        logger.info(f"Output structure: {self.output_path}/year=YYYY/month=MM/day=DD/*.parquet")
        
        # Generate months to process
        months = self.generate_date_range()
        
        # Process each month with dynamically generated table name
        summary_results = []
        for year_month in months:
            # Construct the actual table name for this month
            actual_table_name = f"{table_name_prefix}_{year_month}"  # e.g., data_202404
            logger.info(f"Processing table: {actual_table_name} for month: {year_month}")
            
            # Pass the constructed table name to process_month
            result = self.process_month(year_month, actual_table_name, datetime_col)
            summary_results.append(result)
        
        # Create summary DataFrame
        summary_df = pd.DataFrame(summary_results)
        
        # Print summary
        self._print_summary(summary_df)
        
        # Save summary to S3
        self._save_summary_to_s3(summary_df)
        
        return summary_df
    
    def _print_summary(self, summary_df: pd.DataFrame) -> None:
        """Print reconciliation summary"""
        logger.info("\n" + "=" * 100)
        logger.info("RECONCILIATION SUMMARY")
        logger.info("=" * 100)
        
        if not summary_df.empty:
            # Filter successful runs
            success_df = summary_df[summary_df['status'] == 'success']
            
            if not success_df.empty:
                total_missing = success_df['missing_count'].sum()
                total_records = success_df['total_mssql_records'].sum()
                avg_completeness = success_df['completeness_pct'].mean()
                
                logger.info(f"Total months processed: {len(summary_df)}")
                logger.info(f"Successful months: {len(success_df)}")
                logger.info(f"Total records in MSSQL: {total_records:,}")
                logger.info(f"Total missing records found: {total_missing:,}")
                logger.info(f"Average completeness: {avg_completeness:.2f}%")
                
                # Show months with missing records
                months_with_missing = success_df[success_df['missing_count'] > 0][['year_month', 'missing_count']]
                if not months_with_missing.empty:
                    logger.info("\n?? Months with missing records:")
                    for _, row in months_with_missing.iterrows():
                        year_month = row['year_month']
                        year = year_month[:4]
                        month = int(year_month[4:])
                        logger.info(f"  ?? {year}-{month:02d}: {row['missing_count']:,} missing records")
                else:
                    logger.info("\n? All months are complete! No missing records found.")
            else:
                logger.warning("No successful processing results")
        
        logger.info("=" * 100)
    
    def _save_summary_to_s3(self, summary_df: pd.DataFrame) -> None:
        """Save reconciliation summary to S3"""
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        summary_path = f"{self.output_path}/reconciliation_summaries"
        
        # Convert pandas to spark and save
        spark_summary_df = self.spark.createDataFrame(summary_df)
        
        # Add timestamp column
        spark_summary_df = spark_summary_df.withColumn("run_timestamp", lit(timestamp))
        
        # Save as parquet
        spark_summary_df.write \
            .mode("overwrite") \
            .option("compression", "snappy") \
            .parquet(f"{summary_path}/summary_{timestamp}")
        
        # Also save as CSV for easy viewing
        csv_path = f"{summary_path}/summary_{timestamp}.csv"
        spark_summary_df.coalesce(1).write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(csv_path)
        
        logger.info(f"Reconciliation summary saved to {summary_path}")
    
    def verify_written_data(self, year: str, month: str, day: str = None) -> DataFrame:
        """
        Verify that data was written correctly to S3.
        
        Args:
            year: Year (e.g., '2024')
            month: Month with padding (e.g., '04')
            day: Optional day with padding (e.g., '05')
            
        Returns:
            DataFrame with written data
        """
        if day:
            s3_path = f"{self.output_path}/year={year}/month={month}/day={day}"
        else:
            s3_path = f"{self.output_path}/year={year}/month={month}"
        
        try:
            df = self.spark.read.parquet(s3_path)
            count = df.count()
            logger.info(f"Verified {count:,} records in S3 at {s3_path}")
            
            # Show schema to confirm all columns are present
            logger.info("Schema of written data:")
            df.printSchema()
            
            # Show partition breakdown
            logger.info("Partition breakdown:")
            df.groupBy("year", "month", "day").count().show()
            
            # Show sample of data with all columns
            logger.info("Sample of written data (first 5 rows):")
            df.show(5, truncate=False)
            
            return df
        except Exception as e:
            logger.error(f"Error verifying data at {s3_path}: {e}")
            return self.spark.createDataFrame([], StructType([]))
    
    def stop(self):
        """Stop the Spark session"""
        self.spark.stop()
        logger.info("Spark session stopped")


# Example usage
if __name__ == "__main__":
    # Configuration
    MSSQL_CONFIG = {
        "server": "172.37.1.93",
        "database": "isw_data_2019",
        "username": "isw_bi_user",
        "password": "Alpha.097$"
    }
    
    # Output path - data will be written directly here
    # Example: "s3a://bigdataarchive/iswdatalake_new/switch_data_92"
    OUTPUT_PATH = "s3a://bigdataarchive/iswdatalake_new/switch_data_92/isw_data_switchoffice"
    
    START_DATE = "2024-04-01"
    END_DATE = "2024-12-31"
    TABLE_NAME_PREFIX = "isw_data_switchoffice"  # Will become data_202404, data_202405, etc.
    DATETIME_COLUMN = "datetime_req"
    
    # Initialize processor
    processor = DataReconciliationProcessor(
        mssql_server=MSSQL_CONFIG["server"],
        mssql_database=MSSQL_CONFIG["database"],
        mssql_username=MSSQL_CONFIG["username"],
        mssql_password=MSSQL_CONFIG["password"],
        output_path=OUTPUT_PATH,
        start_date=START_DATE,
        end_date=END_DATE
    )
    
    try:
        # Run reconciliation to find and write missing records
        logger.info("?? Starting data reconciliation process...")
        summary = processor.run_reconciliation(
            table_name_prefix=TABLE_NAME_PREFIX,
            datetime_col=DATETIME_COLUMN
        )
        
        # Display summary
        print("\n" + "=" * 100)
        print("RECONCILIATION COMPLETE")
        print("=" * 100)
        print(summary.to_string(index=False))
        
        # Optional: Verify written data for a specific date
        # verified_df = processor.verify_written_data("2024", "04", "05")
        
    except Exception as e:
        logger.error(f"Error during reconciliation: {e}")
        raise
    finally:
        processor.stop()