#!/usr/bin/env python3
"""
Run the Medallion Architecture Pipeline
"""

import os
import sys
import time
from pathlib import Path

# Add src to Python path
sys.path.insert(0, str(Path(__file__).parent / "src"))

def check_pyspark_installation():
    """Check if PySpark is installed"""
    try:
        import pyspark
        print("✅ PySpark is installed")
        return True
    except ImportError:
        print("❌ PySpark is not installed")
        print("Please install PySpark using:")
        print("pip install pyspark delta-spark")
        return False

def check_delta_lake_installation():
    """Check if Delta Lake is installed"""
    try:
        import delta
        print("✅ Delta Lake is installed")
        return True
    except ImportError:
        print("❌ Delta Lake is not installed")
        print("Please install Delta Lake using:")
        print("pip install delta-spark")
        return False

def main():
    """Main function to run the Medallion pipeline"""
    print("🚀 Starting Medallion Architecture Pipeline")
    print("=" * 50)
    
    # Check dependencies
    if not check_pyspark_installation():
        return 1
    
    if not check_delta_lake_installation():
        return 1
    
    try:
        from src.spark.medallion_architecture import medallion_pipeline
        from src.utils.logger import get_logger
        
        logger = get_logger(__name__)
        
        print("✅ Dependencies check passed")
        print("🔄 Starting Medallion pipeline...")
        
        # Start the pipeline
        landing_query, raw_query, trust_query = medallion_pipeline.start_medallion_pipeline()
        
        print("✅ Medallion pipeline started successfully!")
        print("\n📊 Pipeline Components:")
        print("   🟢 Landing Layer: Consuming from Kafka")
        print("   🟡 Raw Layer: Processing with data quality checks")
        print("   🔴 Trust Layer: Applying business logic and deduplication")
        print("\n📈 Analytics Views Created:")
        print("   - latest_stock_prices")
        print("   - high_volatility_stocks")
        print("   - volume_analysis")
        
        print("\n⏳ Pipeline is running... Press Ctrl+C to stop")
        
        # Monitor pipeline status
        while True:
            try:
                status = medallion_pipeline.get_pipeline_status()
                if status.get("status") == "running":
                    print(f"\r📊 Records - Landing: {status.get('landing_records', 0)}, "
                          f"Raw: {status.get('raw_records', 0)}, "
                          f"Trust: {status.get('trust_records', 0)}", end="")
                else:
                    print(f"\n❌ Pipeline error: {status.get('error', 'Unknown error')}")
                    break
                time.sleep(10)
            except KeyboardInterrupt:
                print("\n\n🛑 Stopping pipeline...")
                medallion_pipeline.stop_pipeline()
                print("✅ Pipeline stopped successfully")
                break
            except Exception as e:
                print(f"\n❌ Error monitoring pipeline: {str(e)}")
                break
                
    except ImportError as e:
        print(f"❌ Import error: {str(e)}")
        print("Please ensure all dependencies are installed")
        return 1
    except Exception as e:
        print(f"❌ Error starting pipeline: {str(e)}")
        return 1
    
    return 0

if __name__ == "__main__":
    sys.exit(main()) 