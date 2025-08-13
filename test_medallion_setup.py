#!/usr/bin/env python3
"""
Test script for Medallion Architecture setup
"""

import sys
import os
from pathlib import Path

def test_imports():
    """Test if all required packages can be imported"""
    print("🧪 Testing Medallion Architecture Setup")
    print("=" * 40)
    
    tests = [
        ("pyspark", "PySpark"),
        ("delta", "Delta Lake"),
        ("kafka", "Kafka Python"),
        ("pandas", "Pandas"),
        ("numpy", "NumPy"),
        ("pydantic", "Pydantic"),
        ("dotenv", "Python-dotenv")
    ]
    
    all_passed = True
    
    for module, name in tests:
        try:
            __import__(module)
            print(f"✅ {name}")
        except ImportError:
            print(f"❌ {name} - Not installed")
            all_passed = False
    
    return all_passed

def test_kafka_connection():
    """Test Kafka connection"""
    print("\n🔌 Testing Kafka Connection")
    print("-" * 30)
    
    try:
        from kafka import KafkaConsumer
        from src.config.settings import config
        
        consumer = KafkaConsumer(
            bootstrap_servers=config.kafka.bootstrap_servers,
            auto_offset_reset='earliest',
            consumer_timeout_ms=5000
        )
        
        # Try to connect
        consumer.topics()
        consumer.close()
        print("✅ Kafka connection successful")
        return True
    except Exception as e:
        print(f"❌ Kafka connection failed: {str(e)}")
        print("   Make sure Kafka is running: make setup-kafka")
        return False

def test_spark_session():
    """Test Spark session creation"""
    print("\n⚡ Testing Spark Session")
    print("-" * 25)
    
    try:
        from pyspark.sql import SparkSession
        
        spark = (SparkSession.builder
                .appName("TestSession")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .getOrCreate())
        
        print("✅ Spark session created successfully")
        print(f"   Spark version: {spark.version}")
        print(f"   Delta Lake version: {spark.conf.get('spark.sql.extensions', 'Not configured')}")
        
        spark.stop()
        return True
    except Exception as e:
        print(f"❌ Spark session creation failed: {str(e)}")
        return False

def test_project_structure():
    """Test project structure and files"""
    print("\n📁 Testing Project Structure")
    print("-" * 30)
    
    required_files = [
        "src/spark/medallion_architecture.py",
        "run_medallion_pipeline.py",
        "requirements_medallion.txt",
        "MEDALLION_ARCHITECTURE.md"
    ]
    
    all_exist = True
    
    for file_path in required_files:
        if os.path.exists(file_path):
            print(f"✅ {file_path}")
        else:
            print(f"❌ {file_path} - Missing")
            all_exist = False
    
    return all_exist

def main():
    """Run all tests"""
    print("🚀 Medallion Architecture Setup Test")
    print("=" * 50)
    
    # Test imports
    imports_ok = test_imports()
    
    # Test project structure
    structure_ok = test_project_structure()
    
    # Test Spark session
    spark_ok = test_spark_session()
    
    # Test Kafka connection
    kafka_ok = test_kafka_connection()
    
    # Summary
    print("\n📊 Test Summary")
    print("=" * 15)
    print(f"Imports: {'✅ PASS' if imports_ok else '❌ FAIL'}")
    print(f"Structure: {'✅ PASS' if structure_ok else '❌ FAIL'}")
    print(f"Spark: {'✅ PASS' if spark_ok else '❌ FAIL'}")
    print(f"Kafka: {'✅ PASS' if kafka_ok else '❌ FAIL'}")
    
    if all([imports_ok, structure_ok, spark_ok, kafka_ok]):
        print("\n🎉 All tests passed! Medallion architecture is ready to use.")
        print("Run: make run-medallion")
        return 0
    else:
        print("\n⚠️  Some tests failed. Please fix the issues above.")
        print("Install dependencies: make install-medallion")
        return 1

if __name__ == "__main__":
    sys.exit(main()) 