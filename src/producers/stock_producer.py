"""
Stock data producer using Strategy pattern for data fetching.
"""

import time
import random
from datetime import datetime
from typing import Dict, Any, Optional, List
import yfinance as yf
from src.producers.base_producer import BaseProducer
from src.config.settings import config
from src.models.stock_data import StockData
from src.utils.logger import get_logger


class DataFetchStrategy:
    """Strategy interface for data fetching"""

    def fetch_data(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Fetch data for a symbol - must be implemented by subclasses"""
        raise NotImplementedError


class MockDataStrategy(DataFetchStrategy):
    """Mock data strategy for testing and development"""

    def __init__(self):
        self.logger = get_logger(__name__)
        self.base_prices = {
            'META': 350.0,
            'AAPL': 150.0,
            'AMZN': 3300.0,
            'NFLX': 500.0,
            'GOOGL': 2800.0
        }
        self.request_count = 0

    def _get_company_name(self, symbol: str) -> str:
        """Get company name for FAANG stocks"""
        company_names = {
            'META': 'Meta Platforms Inc.',
            'AAPL': 'Apple Inc.',
            'AMZN': 'Amazon.com Inc.',
            'NFLX': 'Netflix Inc.',
            'GOOGL': 'Alphabet Inc.'
        }
        return company_names.get(symbol, f"Mock {symbol}")

    def fetch_data(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Generate mock stock data"""
        import random
        
        self.request_count += 1
        
        # Simulate some delay
        time.sleep(0.1)
        
        # Get base price or use default
        base_price = self.base_prices.get(symbol, 100.0)
        
        # Add some realistic price movement
        price_change_pct = random.uniform(-5.0, 5.0)
        current_price = base_price * (1 + price_change_pct / 100)
        
        # Generate volume
        volume = random.randint(1000000, 10000000)
        
        # Calculate other metrics
        open_price = base_price
        high = max(current_price, open_price) * random.uniform(1.0, 1.02)
        low = min(current_price, open_price) * random.uniform(0.98, 1.0)
        
        self.logger.info(f"Generated mock data for {symbol}: ${current_price:.2f} ({price_change_pct:.2f}%)")
        
        return {
            'symbol': symbol,
            'price': round(current_price, 2),
            'volume': int(volume),
            'price_change': round(price_change_pct, 2),
            'open_price': round(open_price, 2),
            'high': round(high, 2),
            'low': round(low, 2),
            'timestamp': datetime.now().isoformat(),
            'company_name': self._get_company_name(symbol),
            'market_cap': int(volume * current_price),
            'pe_ratio': random.uniform(10.0, 30.0)
        }


class YahooFinanceStrategy(DataFetchStrategy):
    """Yahoo Finance data fetching strategy with rate limiting"""

    def __init__(self):
        self.logger = get_logger(__name__)
        self.request_count = 0
        self.last_request_time = 0
        self.min_request_interval = 5.0  # Increased to 5 seconds between requests
        self.max_requests_per_minute = 10  # More conservative limit
        self.backoff_time = 5.0  # Start with 5 seconds backoff
        self.max_backoff = 120.0  # Max 2 minutes backoff
        self.consecutive_failures = 0
        self.max_consecutive_failures = 3

    def _rate_limit(self):
        """Implement rate limiting with exponential backoff"""
        current_time = time.time()
        
        # Ensure minimum interval between requests
        time_since_last = current_time - self.last_request_time
        if time_since_last < self.min_request_interval:
            sleep_time = self.min_request_interval - time_since_last
            self.logger.info(f"Rate limiting: waiting {sleep_time:.1f} seconds")
            time.sleep(sleep_time)
        
        # Add some jitter to avoid synchronized requests
        jitter = random.uniform(1.0, 3.0)  # Increased jitter
        self.logger.info(f"Adding jitter: {jitter:.1f} seconds")
        time.sleep(jitter)
        
        self.last_request_time = time.time()

    def _handle_rate_limit(self, symbol: str):
        """Handle rate limiting with exponential backoff"""
        self.consecutive_failures += 1
        self.logger.warning(f"Rate limit detected for {symbol}, backing off for {self.backoff_time:.1f} seconds")
        self.logger.warning(f"Consecutive failures: {self.consecutive_failures}")
        
        time.sleep(self.backoff_time)
        
        # Exponential backoff with max limit
        self.backoff_time = min(self.backoff_time * 2, self.max_backoff)
        
        # If too many consecutive failures, increase the base interval
        if self.consecutive_failures >= self.max_consecutive_failures:
            self.min_request_interval = min(self.min_request_interval * 1.5, 30.0)
            self.logger.warning(f"Increased minimum request interval to {self.min_request_interval:.1f} seconds")

    def _reset_failure_count(self):
        """Reset failure count on successful request"""
        if self.consecutive_failures > 0:
            self.logger.info(f"Resetting failure count from {self.consecutive_failures}")
            self.consecutive_failures = 0
            self.backoff_time = 5.0  # Reset backoff
            self.min_request_interval = 5.0  # Reset interval

    def fetch_data(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Fetch stock data from Yahoo Finance with rate limiting"""
        self._rate_limit()
        
        try:
            ticker = yf.Ticker(symbol)
            
            # Use a more conservative approach - get basic info first
            try:
                info = ticker.info
            except Exception as e:
                self.logger.warning(f"Could not fetch info for {symbol}: {str(e)}")
                info = {'longName': symbol}
            
            # Get current price and volume with error handling
            try:
                hist = ticker.history(period="1d", interval="1m")
                if hist.empty:
                    self.logger.warning(f"No historical data available for {symbol}")
                    return None

                current_price = hist['Close'].iloc[-1]
                current_volume = hist['Volume'].iloc[-1]

                # Calculate price change
                open_price = hist['Open'].iloc[0]
                price_change = ((current_price - open_price) / open_price) * 100

                # Reset failure count on successful request
                self._reset_failure_count()

                return {
                    'symbol': symbol,
                    'price': round(current_price, 2),
                    'volume': int(current_volume),
                    'price_change': round(price_change, 2),
                    'open_price': round(open_price, 2),
                    'high': round(hist['High'].max(), 2),
                    'low': round(hist['Low'].min(), 2),
                    'timestamp': datetime.now().isoformat(),
                    'company_name': info.get('longName', symbol),
                    'market_cap': info.get('marketCap', 0),
                    'pe_ratio': info.get('trailingPE', 0)
                }

            except Exception as e:
                self.logger.error(f"Error fetching historical data for {symbol}: {str(e)}")
                return None

        except Exception as e:
            error_str = str(e)
            if "429" in error_str or "Too Many Requests" in error_str:
                self._handle_rate_limit(symbol)
                return None
            else:
                self.logger.error(f"Error fetching data for {symbol}: {error_str}")
                return None


class StockDataProducer(BaseProducer):
    """Stock data producer with alert detection and improved rate limiting"""

    def __init__(self, use_mock_data=False):
        super().__init__(config.kafka.stock_data_topic)
        
        # Choose data strategy based on configuration
        if use_mock_data:
            self.data_strategy = MockDataStrategy()
            self.logger = get_logger(__name__)
            self.logger.info("Using Mock Data Strategy for testing/development")
        else:
            self.data_strategy = YahooFinanceStrategy()
            self.logger = get_logger(__name__)
            self.logger.info("Using Yahoo Finance Strategy")
        
        self.previous_data = {}
        self.successful_fetches = 0
        self.failed_fetches = 0

    def generate_data(self) -> List[Dict[str, Any]]:
        """Generate stock data for all configured symbols with improved error handling"""
        data_list = []
        successful_count = 0

        for symbol in config.stock.symbols:
            try:
                stock_data = self.data_strategy.fetch_data(symbol)
                if stock_data:
                    # Validate data using Pydantic model
                    validated_data = StockData(**stock_data)
                    data_dict = validated_data.dict()



                    data_list.append(data_dict)
                    successful_count += 1
                    self.successful_fetches += 1
                else:
                    self.failed_fetches += 1

            except Exception as e:
                self.logger.error(f"Error processing {symbol}: {str(e)}")
                self.failed_fetches += 1

        self.logger.info(f"Successfully fetched data for {successful_count}/{len(config.stock.symbols)} symbols")
        return data_list



    def run(self):
        """Override run method to handle multiple data points with better error handling"""
        self.logger.info(f"Starting Stock Data Producer for {len(config.stock.symbols)} symbols")
        self.logger.info(f"Refresh interval: {config.stock.refresh_interval} seconds")

        while True:
            try:
                data_list = self.generate_data()
                
                if data_list:
                    for data in data_list:
                        self.publish(data, data['symbol'])
                    
                    self.logger.info(f"Published data for {len(data_list)} symbols")
                else:
                    self.logger.warning("No data fetched in this cycle")

                # Log statistics periodically
                total_requests = self.successful_fetches + self.failed_fetches
                if total_requests > 0:
                    success_rate = (self.successful_fetches / total_requests) * 100
                    self.logger.info(f"Success rate: {success_rate:.1f}% ({self.successful_fetches}/{total_requests})")

                time.sleep(config.stock.refresh_interval)

            except KeyboardInterrupt:
                self.logger.info("Received interrupt signal, shutting down...")
                break
            except Exception as e:
                self.logger.error(f"Error in main loop: {str(e)}")
                time.sleep(config.stock.refresh_interval)

        self.close()
