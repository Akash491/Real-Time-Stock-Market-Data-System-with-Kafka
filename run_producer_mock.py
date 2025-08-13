#!/usr/bin/env python3
"""
Run the stock producer with mock data for testing and development.
"""

import os
import sys

# Set environment variables for testing
os.environ['STOCK_SYMBOLS'] = 'META,AAPL,AMZN,NFLX,GOOGL'
os.environ['REFRESH_INTERVAL'] = '10'  # Faster refresh for testing
os.environ['LOG_LEVEL'] = 'INFO'

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from src.producers.stock_producer import StockDataProducer
from src.utils.logger import get_logger

def main():
    """Run the stock producer with mock data"""
    logger = get_logger(__name__)
    
    logger.info("Starting Stock Producer with Mock Data...")
    logger.info("This is for testing and development purposes")
    logger.info("Symbols: META, AAPL, AMZN, NFLX, GOOGL")
    logger.info("Refresh interval: 10 seconds")
    logger.info("No rate limiting needed with mock data")
    
    try:
        # Use mock data strategy
        producer = StockDataProducer(use_mock_data=True)
        producer.run()
    except KeyboardInterrupt:
        logger.info("Producer stopped by user")
    except Exception as e:
        logger.error(f"Producer error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main() 