"""
Medallion Architecture Implementation using PySpark
Landing -> Raw -> Trust layers with real-time Kafka consumption
"""

import os
import sys
from datetime import datetime
from typing import Dict, Any, Optional
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, current_timestamp, lit, when, 
    from_json
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    LongType, TimestampType
)
from src.config.settings import config
from src.utils.logger import get_logger


class MedallionArchitecture:
    """Medallion Architecture implementation with three data layers"""

    def __init__(self):
        self.logger = get_logger(__name__)
        self.spark = self._create_spark_session()
        self.landing_path = "data/landing"
        self.raw_path = "data/raw"
        self.trust_path = "data/trust"
        
        # Create directories if they don't exist
        self._create_directories()
        
        # Define stock data schema
        self.stock_schema = StructType([
            StructField("symbol", StringType(), False),
            StructField("price", DoubleType(), False),
            StructField("volume", LongType(), False),
            StructField("price_change", DoubleType(), False),
            StructField("open_price", DoubleType(), False),
            StructField("high", DoubleType(), False),
            StructField("low", DoubleType(), False),
            StructField("timestamp", StringType(), False),
            StructField("company_name", StringType(), True),
            StructField("market_cap", LongType(), True),
            StructField("pe_ratio", DoubleType(), True)
        ])

    def _create_spark_session(self) -> SparkSession:
        """Create Spark session with Kafka and Delta Lake support"""
        return (SparkSession.builder
                .appName("StockMarketMedallionArchitecture")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .config("spark.jars.packages", 
                       "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,"
                       "io.delta:delta-core_2.12:2.4.0")
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                .config("spark.sql.adaptive.skewJoin.enabled", "true")
                # Fix for "Too large frame" error
                .config("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold", "0")
                .config("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1MB")
                .config("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "1")
                # Network and memory configurations
                .config("spark.network.timeout", "800s")
                .config("spark.executor.heartbeatInterval", "60s")
                .config("spark.sql.broadcastTimeout", "3600")
                .config("spark.sql.execution.arrow.pyspark.enabled", "true")
                .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
                # Memory configurations
                .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
                .config("spark.sql.files.maxPartitionBytes", "128m")
                .config("spark.sql.files.openCostInBytes", "4194304")
                # Local mode optimizations
                .config("spark.driver.memory", "2g")
                .config("spark.driver.maxResultSize", "1g")
                .config("spark.sql.shuffle.partitions", "10")
                .config("spark.default.parallelism", "4")
                .master("local[*]")
                .getOrCreate())

    def _create_directories(self):
        """Create data directories if they don't exist"""
        for path in [self.landing_path, self.raw_path, self.trust_path]:
            os.makedirs(path, exist_ok=True)
            self.logger.info(f"Created directory: {path}")

    def create_landing_table(self):
        """Create landing table for initial data ingestion"""
        landing_schema = self.stock_schema.add("landing_processed_at", TimestampType())
        
        # Create landing table as Delta table
        empty_df = self.spark.createDataFrame([], landing_schema)
        empty_df.write.format("delta").mode("overwrite").saveAsTable("landing_stock_data")
        
        self.logger.info("Created landing table: landing_stock_data")

    def create_raw_table(self):
        """Create raw table with additional processing metadata"""
        raw_schema = (self.stock_schema
                     .add("raw_processed_at", TimestampType()))
        
        empty_df = self.spark.createDataFrame([], raw_schema)
        empty_df.write.format("delta").mode("overwrite").saveAsTable("raw_stock_data")
        
        self.logger.info("Created raw table: raw_stock_data")

    def create_trust_table(self):
        """Create trust table with deduplication and business logic"""
        trust_schema = (self.stock_schema
                       .add("trust_processed_at", TimestampType())
                       .add("is_latest", StringType())
                       .add("price_category", StringType())
                       .add("volume_category", StringType()))
        
        empty_df = self.spark.createDataFrame([], trust_schema)
        empty_df.write.format("delta").mode("overwrite").saveAsTable("trust_stock_data")
        
        self.logger.info("Created trust table: trust_stock_data")

    def consume_from_kafka(self) -> DataFrame:
        """Consume real-time data from Kafka"""
        kafka_df = (self.spark
                   .readStream
                   .format("kafka")
                   .option("kafka.bootstrap.servers", config.kafka.bootstrap_servers)
                   .option("subscribe", config.kafka.stock_data_topic)
                   .option("startingOffsets", "latest")
                   .load())
        
        # Parse JSON data
        parsed_df = (kafka_df
                    .selectExpr("CAST(value AS STRING) as json_data")
                    .select(from_json(col("json_data"), self.stock_schema).alias("data"))
                    .select("data.*")
                    .withColumn("landing_processed_at", current_timestamp()))
        print(f"Parsed DataFrame: {parsed_df.count()}")
        return parsed_df

    def write_to_landing(self, df: DataFrame):
        """Write data to landing layer"""
        return (df.writeStream
                .format("delta")
                .outputMode("append")
                .option("checkpointLocation", f"{self.landing_path}/checkpoints")
                .option("mergeSchema", "true")
                .trigger(processingTime="10 seconds")
                .toTable("landing_stock_data"))

    def process_raw_layer(self):
        """Process data from landing to raw layer"""
        landing_df = self.spark.readStream.format("delta").table("landing_stock_data")
        
        raw_df = (landing_df
                 .withColumn("raw_processed_at", current_timestamp())
                 .withColumn("data_quality_score", self._calculate_data_quality_score()))
        
        return (raw_df.writeStream
                .format("delta")
                .outputMode("append")
                .option("checkpointLocation", f"{self.raw_path}/checkpoints")
                .option("mergeSchema", "true")
                .trigger(processingTime="30 seconds")
                .toTable("raw_stock_data"))

    def process_trust_layer(self):
        """Process data from raw to trust layer with deduplication and business logic"""
        raw_df = self.spark.readStream.format("delta").table("raw_stock_data")
        
        # Apply business logic and deduplication
        trust_df = (raw_df
                   .withColumn("trust_processed_at", current_timestamp())
                   .withColumn("price_category", 
                              when(col("price_change") > 5, "high_volatility")
                              .when(col("price_change") > 2, "medium_volatility")
                              .otherwise("low_volatility"))
                   .withColumn("volume_category",
                              when(col("volume") > 10000000, "high_volume")
                              .when(col("volume") > 5000000, "medium_volume")
                              .otherwise("low_volume"))
                   .withColumn("is_latest", lit("Y")))
        
        # Convert timestamp string to timestamp type and apply time-based deduplication
        deduplicated_df = (trust_df
                          .withColumn("timestamp_ts", col("timestamp").cast("timestamp"))
                          .withWatermark("timestamp_ts", "1 minute")
                          .dropDuplicates(["symbol", "timestamp_ts"])
                          .drop("timestamp_ts"))
        
        return (deduplicated_df.writeStream
                .format("delta")
                .outputMode("append")
                .option("checkpointLocation", f"{self.trust_path}/checkpoints")
                .option("mergeSchema", "true")
                .trigger(processingTime="60 seconds")
                .toTable("trust_stock_data"))

    def _calculate_data_quality_score(self):
        """Calculate data quality score based on completeness and validity"""
        return (when(col("symbol").isNotNull() & 
                    col("price").isNotNull() & 
                    col("volume").isNotNull(), 100)
                .when(col("symbol").isNotNull() & 
                     (col("price").isNotNull() | col("volume").isNotNull()), 75)
                .when(col("symbol").isNotNull(), 50)
                .otherwise(0))

    def perform_upsert_to_trust(self):
        """Perform upsert operation to trust layer"""
        # Read latest data from raw layer
        raw_df = self.spark.read.format("delta").table("raw_stock_data")
        
        # Read existing trust data
        trust_df = self.spark.read.format("delta").table("trust_stock_data")
        
        # Prepare new data for upsert
        new_data = (raw_df
                   .withColumn("trust_processed_at", current_timestamp())
                   .withColumn("is_latest", lit("Y")))
        
        # Perform upsert using Delta Lake merge
        (trust_df.alias("target")
         .merge(new_data.alias("source"), 
                "target.symbol = source.symbol AND target.timestamp = source.timestamp")
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())

    def create_analytics_views(self):
        """Create analytics views for business users"""
        # Create view for latest stock prices
        self.spark.sql("""
            CREATE OR REPLACE VIEW latest_stock_prices AS
            SELECT 
                symbol,
                company_name,
                price,
                price_change,
                volume,
                price_category,
                volume_category,
                trust_processed_at
            FROM trust_stock_data
            WHERE is_latest = 'Y'
            ORDER BY symbol
        """)
        
        # Create view for high volatility stocks
        self.spark.sql("""
            CREATE OR REPLACE VIEW high_volatility_stocks AS
            SELECT 
                symbol,
                company_name,
                price,
                price_change,
                volume,
                trust_processed_at
            FROM trust_stock_data
            WHERE price_category = 'high_volatility'
            AND is_latest = 'Y'
            ORDER BY ABS(price_change) DESC
        """)
        
        # Create view for volume analysis
        self.spark.sql("""
            CREATE OR REPLACE VIEW volume_analysis AS
            SELECT 
                symbol,
                company_name,
                volume,
                volume_category,
                price,
                trust_processed_at
            FROM trust_stock_data
            WHERE volume_category = 'high_volume'
            AND is_latest = 'Y'
            ORDER BY volume DESC
        """)
        
        self.logger.info("Created analytics views: latest_stock_prices, high_volatility_stocks, volume_analysis")

    def start_medallion_pipeline(self):
        """Start the complete Medallion architecture pipeline"""
        self.logger.info("Starting Medallion Architecture Pipeline...")
        
        # Create tables
        self.create_landing_table()
        self.create_raw_table()
        self.create_trust_table()
        
        # Start streaming pipeline
        landing_query = self.write_to_landing(self.consume_from_kafka())
        raw_query = self.process_raw_layer()
        trust_query = self.process_trust_layer()
        
        # Create analytics views
        self.create_analytics_views()
        
        self.logger.info("Medallion pipeline started successfully!")
        self.logger.info("Landing layer: Consuming from Kafka")
        self.logger.info("Raw layer: Processing with data quality checks")
        self.logger.info("Trust layer: Applying business logic and deduplication")
        
        return landing_query, raw_query, trust_query

    def get_pipeline_status(self) -> Dict[str, Any]:
        """Get status of all pipeline components"""
        try:
            landing_count = self.spark.sql("SELECT COUNT(*) as count FROM landing_stock_data").collect()[0]["count"]
            raw_count = self.spark.sql("SELECT COUNT(*) as count FROM raw_stock_data").collect()[0]["count"]
            trust_count = self.spark.sql("SELECT COUNT(*) as count FROM trust_stock_data").collect()[0]["count"]
            
            return {
                "landing_records": landing_count,
                "raw_records": raw_count,
                "trust_records": trust_count,
                "status": "running"
            }
        except Exception as e:
            return {
                "error": str(e),
                "status": "error"
            }

    def stop_pipeline(self):
        """Stop all streaming queries"""
        self.spark.streams.active
        for query in self.spark.streams.active:
            query.stop()
        self.logger.info("Stopped all streaming queries")


# Global instance
medallion_pipeline = MedallionArchitecture() 