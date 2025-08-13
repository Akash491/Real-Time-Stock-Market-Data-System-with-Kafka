#!/usr/bin/env python3
"""
Test Spark Configuration
"""

import sys
from pathlib import Path

# Add src to Python path
sys.path.insert(0, str(Path(__file__).parent / "src"))

def test_spark_session():
    """Test if Spark session can be created without errors"""
    try:
        from pyspark.sql import SparkSession
        from src.spark.medallion_architecture import MedallionArchitecture
        
        print("🚀 Testing Spark session creation...")
        
        # Create Medallion Architecture instance
        medallion = MedallionArchitecture()
        
        # Test basic operations
        spark = medallion.spark
        
        # Create a simple test DataFrame
        test_data = [("AAPL", 150.0, "2024-01-01"), ("GOOGL", 2800.0, "2024-01-01")]
        df = spark.createDataFrame(test_data, ["symbol", "price", "date"])
        
        print(f"✅ Spark session created successfully")
        print(f"✅ Test DataFrame created with {df.count()} rows")
        
        # Test a simple query
        result = df.filter(df.price > 100).count()
        print(f"✅ Query executed successfully: {result} stocks with price > 100")
        
        # Clean up
        spark.stop()
        print("✅ Spark session stopped successfully")
        
        return True
        
    except Exception as e:
        print(f"❌ Error testing Spark configuration: {e}")
        import traceback
        traceback.print_exc()
        return False

def main():
    """Main test function"""
    print("🧪 Testing Spark Configuration")
    print("=" * 40)
    
    success = test_spark_session()
    
    if success:
        print("\n✅ All tests passed! Spark configuration is working correctly.")
        print("🚀 You can now run the Medallion Architecture pipeline.")
    else:
        print("\n❌ Tests failed. Please check the error messages above.")
        return 1
    
    return 0

if __name__ == "__main__":
    sys.exit(main()) 