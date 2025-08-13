#!/bin/bash

echo "Setting up Colima and Kafka infrastructure..."

# Check if Colima is installed
if ! command -v colima &> /dev/null; then
    echo "Colima is not installed. Please install it first:"
    echo "brew install colima"
    exit 1
fi

# Start Colima if not running
if ! colima status &> /dev/null; then
    echo "Starting Colima..."
    colima start --memory 4 --cpu 2 --disk 20
else
    echo "Colima is already running"
fi

# Wait for Colima to be ready
echo "Waiting for Colima to be ready..."
sleep 10

# Start Kafka infrastructure
echo "Starting Kafka infrastructure..."
docker-compose up -d

echo "Waiting for services to be ready..."
sleep 30

echo "Kafka infrastructure is ready!"
echo "Kafka UI: http://localhost:8080"
echo "Kafka Broker: localhost:9092"
echo "Zookeeper: localhost:2181" 