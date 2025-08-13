# Medallion Architecture Implementation

## Overview

This implementation provides a complete Medallion Architecture using PySpark and Delta Lake for real-time stock market data processing. The architecture consists of three layers: **Landing**, **Raw**, and **Trust**.

## Architecture Layers

### 🟢 Landing Layer
- **Purpose**: Initial data ingestion from Kafka
- **Processing**: Minimal processing, just parsing JSON and adding timestamp
- **Storage**: Delta Lake format
- **Table**: `landing_stock_data`
- **Columns Added**: `landing_processed_at`

### 🟡 Raw Layer  
- **Purpose**: Data quality checks and basic transformations
- **Processing**: 
  - Data quality scoring
  - Schema validation
  - Basic transformations
- **Storage**: Delta Lake format
- **Table**: `raw_stock_data`
- **Columns Added**: `raw_processed_at`, `data_quality_score`

### 🔴 Trust Layer
- **Purpose**: Business logic, deduplication, and analytics-ready data
- **Processing**:
  - Deduplication by symbol and timestamp
  - Business categorization (volatility, volume categories)
  - Latest record flagging
- **Storage**: Delta Lake format
- **Table**: `trust_stock_data`
- **Columns Added**: `trust_processed_at`, `is_latest`, `price_category`, `volume_category`

## Data Flow

```
Kafka → Landing → Raw → Trust → Analytics Views
```

## Features

### ✅ Real-time Processing
- Stream processing from Kafka
- Micro-batch processing with configurable intervals
- Real-time data quality monitoring

### ✅ Data Quality
- Completeness scoring (0-100)
- Schema validation
- Data type enforcement

### ✅ Business Logic
- **Price Categories**:
  - High Volatility: >5% change
  - Medium Volatility: 2-5% change  
  - Low Volatility: <2% change

- **Volume Categories**:
  - High Volume: >10M shares
  - Medium Volume: 5-10M shares
  - Low Volume: <5M shares

### ✅ Deduplication
- Window-based deduplication by symbol
- Latest record identification
- Upsert operations using Delta Lake merge

### ✅ Analytics Views
- `latest_stock_prices`: Current prices for all stocks
- `high_volatility_stocks`: Stocks with high price volatility
- `volume_analysis`: High volume stock analysis

## Installation

### 1. Install Dependencies
```bash
pip install -r requirements_medallion.txt
```

### 2. Verify Installation
```bash
python run_medallion_pipeline.py
```

## Usage

### Start the Pipeline
```bash
python run_medallion_pipeline.py
```

### Monitor Pipeline Status
The script provides real-time monitoring:
- Record counts for each layer
- Pipeline health status
- Error reporting

### Stop the Pipeline
Press `Ctrl+C` to gracefully stop the pipeline.

## Configuration

### Kafka Configuration
```python
# In src/config/settings.py
kafka_config = KafkaConfig(
    bootstrap_servers='localhost:9092',
    stock_data_topic='stock-data',
    auto_offset_reset='latest'
)
```

### Processing Intervals
- **Landing**: 10 seconds
- **Raw**: 30 seconds  
- **Trust**: 60 seconds

## Data Schema

### Stock Data Schema
```python
StructType([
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
```

### Processing Metadata
Each layer adds processing metadata:
- `landing_processed_at`: Timestamp when data entered landing layer
- `raw_processed_at`: Timestamp when data entered raw layer
- `trust_processed_at`: Timestamp when data entered trust layer
- `is_latest`: Flag indicating if this is the latest record for the symbol

## Analytics Queries

### Latest Stock Prices
```sql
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
```

### High Volatility Stocks
```sql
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
```

### Volume Analysis
```sql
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
```

## Monitoring and Troubleshooting

### Pipeline Status
```python
status = medallion_pipeline.get_pipeline_status()
print(f"Landing: {status['landing_records']}")
print(f"Raw: {status['raw_records']}")
print(f"Trust: {status['trust_records']}")
```

### Common Issues

1. **PySpark Installation**
   ```bash
   pip install pyspark delta-spark
   ```

2. **Kafka Connection**
   - Ensure Kafka is running: `make setup-kafka`
   - Check bootstrap servers configuration

3. **Delta Lake Permissions**
   - Ensure write permissions to data directories
   - Check disk space availability

## Performance Optimization

### Spark Configuration
```python
.config("spark.sql.adaptive.enabled", "true")
.config("spark.sql.adaptive.coalescePartitions.enabled", "true")
.config("spark.sql.adaptive.skewJoin.enabled", "true")
```

### Partitioning Strategy
- Delta Lake automatic partitioning
- Optimized for time-series data
- Efficient upsert operations

## Data Retention

### Checkpoint Locations
- Landing: `data/landing/checkpoints`
- Raw: `data/raw/checkpoints`
- Trust: `data/trust/checkpoints`

### Data Cleanup
Implement data retention policies based on business requirements:
- Landing: 7 days
- Raw: 30 days
- Trust: 1 year

## Integration with Existing System

The Medallion architecture integrates seamlessly with the existing stock market data system:

1. **Kafka Producer**: Generates FAANG stock data
2. **Medallion Pipeline**: Consumes and processes the data
3. **Analytics**: Provides business-ready data for analysis

## Next Steps

1. **Data Lineage**: Implement data lineage tracking
2. **Monitoring**: Add comprehensive monitoring and alerting
3. **Data Quality**: Enhance data quality rules and validation
4. **Performance**: Optimize for higher throughput
5. **Security**: Add data encryption and access controls 