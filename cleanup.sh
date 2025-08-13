#!/bin/bash

echo "🧹 Cleaning up Real-Time Stock Market Data System..."

# Stop all Python processes
echo "Stopping Python processes..."
pkill -f "stock_producer.py"
pkill -f "stock_consumer.py"
pkill -f "web_dashboard.py"
pkill -f "start_system.py"

# Stop Kafka infrastructure
echo "Stopping Kafka infrastructure..."
docker-compose down --volumes --remove-orphans

# Stop Colima (optional - uncomment if you want to stop Colima completely)
# echo "Stopping Colima..."
# colima stop

echo "✅ Cleanup completed!"
echo ""
echo "To restart the system:"
echo "  python start_system.py"
echo ""
echo "To start Colima again:"
echo "  colima start --memory 4 --cpu 2 --disk 20" 