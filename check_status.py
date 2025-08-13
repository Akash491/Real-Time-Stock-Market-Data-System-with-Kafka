#!/usr/bin/env python3
"""
Status check script for the Real-Time Stock Market Data System.
"""

import requests
import subprocess
import sys
import time
from datetime import datetime

def check_kafka_infrastructure():
    """Check if Kafka infrastructure is running"""
    print("🔍 Checking Kafka Infrastructure...")
    
    try:
        result = subprocess.run(['docker', 'ps'], capture_output=True, text=True)
        if result.returncode == 0:
            if 'kafka' in result.stdout and 'zookeeper' in result.stdout:
                print("✅ Kafka infrastructure is running")
                return True
            else:
                print("❌ Kafka infrastructure is not running")
                return False
        else:
            print("❌ Docker is not running")
            return False
    except Exception as e:
        print(f"❌ Error checking Kafka: {e}")
        return False

def check_web_dashboard():
    """Check if web dashboard is accessible"""
    print("🔍 Checking Web Dashboard...")
    
    try:
        response = requests.get('http://localhost:5000', timeout=5)
        if response.status_code == 200:
            print("✅ Web dashboard is accessible at http://localhost:5000")
            return True
        else:
            print(f"❌ Web dashboard returned status code: {response.status_code}")
            return False
    except requests.exceptions.ConnectionError:
        print("❌ Web dashboard is not accessible")
        return False
    except Exception as e:
        print(f"❌ Error checking web dashboard: {e}")
        return False

def check_kafka_ui():
    """Check if Kafka UI is accessible"""
    print("🔍 Checking Kafka UI...")
    
    try:
        response = requests.get('http://localhost:8080', timeout=5)
        if response.status_code == 200:
            print("✅ Kafka UI is accessible at http://localhost:8080")
            return True
        else:
            print(f"❌ Kafka UI returned status code: {response.status_code}")
            return False
    except requests.exceptions.ConnectionError:
        print("❌ Kafka UI is not accessible")
        return False
    except Exception as e:
        print(f"❌ Error checking Kafka UI: {e}")
        return False

def check_processes():
    """Check if Python processes are running"""
    print("🔍 Checking Python Processes...")
    
    try:
        result = subprocess.run(['ps', 'aux'], capture_output=True, text=True)
        if result.returncode == 0:
            lines = result.stdout.split('\n')
            producer_running = any('run_producer_mock.py' in line for line in lines)
            web_running = any('main.py --component web' in line for line in lines)
            
            if producer_running:
                print("✅ Mock producer is running")
            else:
                print("❌ Mock producer is not running")
                
            if web_running:
                print("✅ Web dashboard process is running")
            else:
                print("❌ Web dashboard process is not running")
                
            return producer_running and web_running
        else:
            print("❌ Error checking processes")
            return False
    except Exception as e:
        print(f"❌ Error checking processes: {e}")
        return False

def check_recent_logs():
    """Check recent log activity"""
    print("🔍 Checking Recent Log Activity...")
    
    try:
        result = subprocess.run(['tail', '-5', 'logs/src.producers.stock_producer.log'], 
                              capture_output=True, text=True)
        if result.returncode == 0 and result.stdout.strip():
            lines = result.stdout.strip().split('\n')
            recent_activity = any('Success rate: 100.0%' in line for line in lines)
            
            if recent_activity:
                print("✅ Recent successful data generation detected")
                return True
            else:
                print("❌ No recent successful data generation")
                return False
        else:
            print("❌ No log activity found")
            return False
    except Exception as e:
        print(f"❌ Error checking logs: {e}")
        return False

def main():
    """Main status check function"""
    print("=" * 60)
    print("Real-Time Stock Market Data System - Status Check")
    print("=" * 60)
    print(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print()
    
    checks = [
        check_kafka_infrastructure,
        check_web_dashboard,
        check_kafka_ui,
        check_processes,
        check_recent_logs
    ]
    
    results = []
    for check in checks:
        result = check()
        results.append(result)
        print()
    
    # Summary
    print("=" * 60)
    print("SUMMARY")
    print("=" * 60)
    
    passed = sum(results)
    total = len(results)
    
    if passed == total:
        print(f"🎉 All {total} checks passed! System is running properly.")
        print()
        print("📊 Access Points:")
        print("   • Web Dashboard: http://localhost:5000")
        print("   • Kafka UI: http://localhost:8080")
        print("   • Kafka Broker: localhost:9092")
        print()
        print("🛠️  Available Commands:")
        print("   • make run-producer-mock     - Run with mock data")
        print("   • make run-producer-conservative - Run with conservative rate limiting")
        print("   • make stop-kafka           - Stop Kafka infrastructure")
        return 0
    else:
        print(f"⚠️  {passed}/{total} checks passed. Some issues detected.")
        print()
        print("🔧 Troubleshooting:")
        print("   • Run 'make setup-kafka' to start Kafka infrastructure")
        print("   • Run 'make run-producer-mock' to start mock producer")
        print("   • Run 'make run-web' to start web dashboard")
        return 1

if __name__ == "__main__":
    sys.exit(main()) 