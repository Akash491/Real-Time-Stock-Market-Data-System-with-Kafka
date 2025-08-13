#!/usr/bin/env python3
"""
Run the stock producer with conservative settings to avoid rate limiting.
"""

import os
import sys

# Set conservative environment variables
os.environ['STOCK_SYMBOLS'] = 'AAPL,GOOGL,MSFT,AMZN,TSLA'
os.environ['REFRESH_INTERVAL'] = '60'  # 1 minute between cycles
os.environ['LOG_LEVEL'] = 'INFO'

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from src.producers.stock_producer import StockDataProducer
from src.utils.logger import get_logger

def main():
    """Run the stock producer with conservative settings"""
    logger = get_logger(__name__)
    
    logger.info("Starting Stock Producer with conservative settings...")
    logger.info("Symbols: AAPL, GOOGL, MSFT, AMZN, TSLA")
    logger.info("Refresh interval: 60 seconds")
    logger.info("Rate limiting: Enabled with exponential backoff")
    
    try:
        producer = StockDataProducer()
        producer.run()
    except KeyboardInterrupt:
        logger.info("Producer stopped by user")
    except Exception as e:
        logger.error(f"Producer error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main() 