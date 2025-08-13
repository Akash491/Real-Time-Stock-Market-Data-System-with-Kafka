#!/usr/bin/env python3
"""
Main entry point for the Real-Time Stock Market Data System.
"""

import sys
import os
import argparse
from pathlib import Path

# Add src to Python path
sys.path.insert(0, str(Path(__file__).parent / "src"))

from src.config.settings import config
from src.utils.logger import get_logger
from src.producers.stock_producer import StockDataProducer
from src.consumers.stock_consumer import StockDataConsumer
from src.web.app import run_app


def main():
    """Main application entry point"""
    parser = argparse.ArgumentParser(description="Real-Time Stock Market Data System")
    parser.add_argument(
        "--component",
        choices=["producer", "consumer", "web", "all"],
        default="all",
        help="Component to run"
    )
    parser.add_argument(
        "--config",
        help="Path to configuration file"
    )
    
    args = parser.parse_args()
    
    # Setup logging
    logger = get_logger("main")
    logger.info("Starting Real-Time Stock Market Data System")
    
    if args.component == "producer":
        run_producer()
    elif args.component == "consumer":
        run_consumer()
    elif args.component == "web":
        run_web()
    elif args.component == "all":
        run_all_components()


def run_producer():
    """Run the stock data producer"""
    logger = get_logger("producer")
    logger.info("Starting Stock Data Producer")
    
    producer = StockDataProducer()
    try:
        producer.run()
    except KeyboardInterrupt:
        logger.info("Producer stopped by user")
    except Exception as e:
        logger.error(f"Producer error: {str(e)}")


def run_consumer():
    """Run the stock data consumer"""
    logger = get_logger("consumer")
    logger.info("Starting Stock Data Consumer")
    
    consumer = StockDataConsumer()
    try:
        consumer.run()
    except KeyboardInterrupt:
        logger.info("Consumer stopped by user")
    except Exception as e:
        logger.error(f"Consumer error: {str(e)}")


def run_web():
    """Run the web dashboard"""
    logger = get_logger("web")
    logger.info("Starting Web Dashboard")
    
    try:
        run_app()
    except KeyboardInterrupt:
        logger.info("Web dashboard stopped by user")
    except Exception as e:
        logger.error(f"Web dashboard error: {str(e)}")


def run_all_components():
    """Run all components (placeholder for orchestration)"""
    logger = get_logger("orchestrator")
    logger.info("Running all components - use individual component flags for now")
    logger.info("Example: python main.py --component producer")


if __name__ == "__main__":
    main() 