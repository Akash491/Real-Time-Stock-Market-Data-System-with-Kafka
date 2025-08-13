.PHONY: help install install-dev clean test lint format type-check run-producer run-consumer run-web run-all setup-kafka stop-kafka logs

# Default target
help:
	@echo "Real-Time Stock Market Data System"
	@echo "=================================="
	@echo ""
	@echo "Available commands:"
	@echo "  install        Install production dependencies"
	@echo "  install-dev    Install development dependencies"
	@echo "  clean          Clean up generated files"
	@echo "  test           Run tests"
	@echo "  lint           Run linting checks"
	@echo "  format         Format code with black"
	@echo "  type-check     Run type checking with mypy"
	@echo "  setup-kafka    Start Kafka infrastructure with Colima"
	@echo "  stop-kafka     Stop Kafka infrastructure"
	@echo "  run-producer   Run stock data producer"
	@echo "  run-producer-conservative  Run producer with conservative rate limiting"
	@echo "  run-producer-mock         Run producer with mock data (for testing)"
	@echo "  run-consumer   Run stock data consumer"
	@echo "  run-web        Run web dashboard"
	@echo "  install-medallion        Install Medallion architecture dependencies"
	@echo "  run-medallion  Run Medallion architecture pipeline"
	@echo "  test-spark     Test Spark configuration"
	@echo "  run-all        Run all components"
	@echo "  status         Check system status"
	@echo "  logs           Show application logs"

# Installation
install:
	pip install -e .

install-dev:
	pip install -e ".[dev]"
	pre-commit install

# Development
clean:
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	find . -type d -name "*.egg-info" -exec rm -rf {} +
	rm -rf build/ dist/ .pytest_cache/ .coverage htmlcov/
	rm -rf logs/*.log

test:
	pytest

lint:
	flake8 src/ tests/
	black --check src/ tests/

format:
	black src/ tests/

type-check:
	mypy src/

# Kafka Infrastructure
setup-kafka:
	./setup_colima.sh

stop-kafka:
	docker-compose down --volumes --remove-orphans

# Application Components
run-producer:
	python main.py --component producer

run-producer-conservative:
	python run_producer_conservative.py

run-producer-mock:
	python run_producer_mock.py

run-consumer:
	python main.py --component consumer

run-web:
	python main.py --component web

install-medallion:
	pip install -r requirements_medallion.txt

run-medallion:
	python run_medallion_pipeline.py

test-medallion:
	python test_medallion_setup.py

test-spark:
	python test_spark_config.py

run-all:
	python main.py --component all

status:
	python check_status.py

# Logging
logs:
	tail -f logs/*.log

# Development workflow
dev-setup: install-dev setup-kafka
	@echo "Development environment setup complete!"
	@echo "Run 'make run-producer' to start the stock data producer"
	@echo "Run 'make run-web' to start the web dashboard"

# Production setup
prod-setup: install setup-kafka
	@echo "Production environment setup complete!"

# Quick start
quick-start: prod-setup
	@echo "Starting all components..."
	@make run-all 