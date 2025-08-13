"""
Stock data consumer with message handlers for processing stock data and alerts.
"""

import time
from datetime import datetime
from typing import Dict, Any, List
from src.consumers.base_consumer import BaseConsumer, MessageHandler
from src.models.stock_data import StockData, StockAlert
from src.config.settings import config
from src.utils.logger import get_logger


class StockDataHandler(MessageHandler):
    """Handler for stock data messages"""

    def __init__(self):
        self.logger = get_logger(__name__)
        self.processed_count = 0
        self.last_prices = {}

    def handle_message(self, message: Dict[str, Any]) -> None:
        """Process stock data message"""
        try:
            # Validate data using Pydantic model
            stock_data = StockData(**message)
            
            # Store last price for comparison
            symbol = stock_data.symbol
            if symbol in self.last_prices:
                price_change = stock_data.price - self.last_prices[symbol]
                price_change_pct = (price_change / self.last_prices[symbol]) * 100
                
                self.logger.info(
                    f"Stock Update - {symbol}: ${stock_data.price:.2f} "
                    f"({price_change_pct:+.2f}%) | Volume: {stock_data.volume:,}"
                )
            else:
                self.logger.info(
                    f"Stock Update - {symbol}: ${stock_data.price:.2f} | "
                    f"Volume: {stock_data.volume:,}"
                )
            
            self.last_prices[symbol] = stock_data.price
            self.processed_count += 1
            
            # Log statistics every 10 messages
            if self.processed_count % 10 == 0:
                self.logger.info(f"Processed {self.processed_count} stock data messages")
                
        except Exception as e:
            self.logger.error(f"Error processing stock data: {str(e)}")


class AlertHandler(MessageHandler):
    """Handler for alert messages"""

    def __init__(self):
        self.logger = get_logger(__name__)
        self.alert_count = 0
        self.alert_types = {}

    def handle_message(self, message: Dict[str, Any]) -> None:
        """Process alert message"""
        try:
            # Validate alert using Pydantic model
            alert = StockAlert(**message)
            
            # Track alert types
            alert_type = alert.type
            if alert_type not in self.alert_types:
                self.alert_types[alert_type] = 0
            self.alert_types[alert_type] += 1
            
            # Log alert with appropriate severity
            if alert_type == 'price_alert':
                self.logger.warning(
                    f"🚨 PRICE ALERT - {alert.symbol}: {alert.message} | "
                    f"Price: ${alert.current_price:.2f} ({alert.price_change:+.2f}%)"
                )
            elif alert_type == 'volume_alert':
                volume_change_pct = alert.volume_change * 100 if alert.volume_change is not None else 0
                self.logger.warning(
                    f"📊 VOLUME ALERT - {alert.symbol}: {alert.message} | "
                    f"Volume: {alert.current_volume:,} ({volume_change_pct:+.1f}%)"
                )
            
            self.alert_count += 1
            
            # Log statistics every 5 alerts
            if self.alert_count % 5 == 0:
                self.logger.info(
                    f"Processed {self.alert_count} alerts - "
                    f"Types: {dict(self.alert_types)}"
                )
                
        except Exception as e:
            self.logger.error(f"Error processing alert: {str(e)}")


class DataAggregator(MessageHandler):
    """Handler for aggregating and analyzing data"""

    def __init__(self):
        self.logger = get_logger(__name__)
        self.stock_data_buffer = []
        self.alert_buffer = []
        self.last_analysis = time.time()
        self.analysis_interval = 60  # Analyze every 60 seconds

    def handle_message(self, message: Dict[str, Any]) -> None:
        """Buffer messages for periodic analysis"""
        current_time = time.time()
        
        # Add message to appropriate buffer
        if 'type' in message and message['type'] in ['price_alert', 'volume_alert']:
            self.alert_buffer.append(message)
        else:
            self.stock_data_buffer.append(message)
        
        # Perform analysis if enough time has passed
        if current_time - self.last_analysis >= self.analysis_interval:
            self._perform_analysis()
            self.last_analysis = current_time

    def _perform_analysis(self) -> None:
        """Perform periodic data analysis"""
        if not self.stock_data_buffer and not self.alert_buffer:
            return
        
        self.logger.info("📈 Performing Data Analysis...")
        
        # Analyze stock data
        if self.stock_data_buffer:
            symbols = set(msg.get('symbol') for msg in self.stock_data_buffer)
            avg_prices = {}
            
            for msg in self.stock_data_buffer:
                symbol = msg.get('symbol')
                price = msg.get('price', 0)
                if symbol not in avg_prices:
                    avg_prices[symbol] = []
                avg_prices[symbol].append(price)
            
            # Calculate averages
            for symbol, prices in avg_prices.items():
                avg_price = sum(prices) / len(prices)
                self.logger.info(f"📊 {symbol} - Avg Price: ${avg_price:.2f} (from {len(prices)} data points)")
            
            self.stock_data_buffer.clear()
        
        # Analyze alerts
        if self.alert_buffer:
            alert_types = {}
            for alert in self.alert_buffer:
                alert_type = alert.get('type', 'unknown')
                if alert_type not in alert_types:
                    alert_types[alert_type] = 0
                alert_types[alert_type] += 1
            
            self.logger.info(f"🚨 Alert Summary: {dict(alert_types)}")
            self.alert_buffer.clear()


class StockDataConsumer(BaseConsumer):
    """Stock data consumer with multiple handlers"""

    def __init__(self):
        # Subscribe to both stock data and alerts topics
        topics = [config.kafka.stock_data_topic, config.kafka.stock_alerts_topic]
        super().__init__(topics, group_id='stock-data-processor')
        
        # Add message handlers
        self.stock_handler = StockDataHandler()
        self.alert_handler = AlertHandler()
        self.aggregator = DataAggregator()
        
        self.add_handler(self.stock_handler)
        self.add_handler(self.alert_handler)
        self.add_handler(self.aggregator)
        
        self.logger.info("Stock Data Consumer initialized with handlers")

    def _notify_handlers(self, message: Dict[str, Any]) -> None:
        """Route messages to appropriate handlers based on message type"""
        try:
            # Check if this is an alert message
            if 'type' in message and message['type'] in ['price_alert', 'volume_alert']:
                # Route to alert handler
                self.alert_handler.handle_message(message)
                self.aggregator.handle_message(message)
            else:
                # Route to stock data handler
                self.stock_handler.handle_message(message)
                self.aggregator.handle_message(message)
        except Exception as e:
            self.logger.error(f"Error routing message: {str(e)}")

    def get_statistics(self) -> Dict[str, Any]:
        """Get consumer statistics"""
        return {
            'processed_stock_messages': self.stock_handler.processed_count,
            'processed_alerts': self.alert_handler.alert_count,
            'alert_types': dict(self.alert_handler.alert_types),
            'last_prices': self.stock_handler.last_prices
        } 