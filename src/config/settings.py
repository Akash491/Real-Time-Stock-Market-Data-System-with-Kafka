"""
Configuration settings for the Real-Time Stock Market Data System.
Uses environment-based configuration with proper defaults.
"""

import os
from typing import List
from dataclasses import dataclass
from dotenv import load_dotenv

# Load environment variables
load_dotenv()


@dataclass
class KafkaConfig:
    """Kafka configuration settings"""
    bootstrap_servers: str
    stock_data_topic: str
    stock_alerts_topic: str
    auto_offset_reset: str = 'latest'
    enable_auto_commit: bool = True
    group_id: str = 'stock-data-consumer'


@dataclass
class StockConfig:
    """Stock data configuration settings"""
    symbols: List[str]
    refresh_interval: int
    price_change_threshold: float
    volume_spike_threshold: float


@dataclass
class WebConfig:
    """Web application configuration settings"""
    host: str
    port: int
    debug: bool
    secret_key: str


@dataclass
class SystemConfig:
    """System-wide configuration settings"""
    kafka: KafkaConfig
    stock: StockConfig
    web: WebConfig
    log_level: str = 'INFO'


class ConfigManager:
    """Configuration manager using Singleton pattern"""

    _instance = None
    _config = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(ConfigManager, cls).__new__(cls)
        return cls._instance

    def __init__(self):
        if self._config is None:
            self._config = self._load_config()

    def _load_config(self) -> SystemConfig:
        """Load configuration from environment variables"""
        kafka_config = KafkaConfig(
            bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
            stock_data_topic=os.getenv('STOCK_DATA_TOPIC', 'stock-data'),
            stock_alerts_topic=os.getenv('STOCK_ALERTS_TOPIC', 'stock-alerts'),
            auto_offset_reset=os.getenv('KAFKA_AUTO_OFFSET_RESET', 'latest'),
            enable_auto_commit=os.getenv('KAFKA_ENABLE_AUTO_COMMIT', 'true').lower() == 'true',
            group_id=os.getenv('KAFKA_GROUP_ID', 'stock-data-consumer')
        )
        default_symbols = [
            'META', 'AAPL', 'AMZN', 'NFLX', 'GOOGL'  # FAANG stocks only
        ]
        stock_config = StockConfig(
            symbols=os.getenv('STOCK_SYMBOLS', ','.join(default_symbols)).split(','),
            refresh_interval=int(os.getenv('REFRESH_INTERVAL', '30')),  # Increased from 5 to 30 seconds
            price_change_threshold=float(os.getenv('PRICE_CHANGE_THRESHOLD', '2.0')),
            volume_spike_threshold=float(os.getenv('VOLUME_SPIKE_THRESHOLD', '1.5'))
        )
        web_config = WebConfig(
            host=os.getenv('WEB_HOST', '0.0.0.0'),
            port=int(os.getenv('WEB_PORT', '5000')),
            debug=os.getenv('WEB_DEBUG', 'false').lower() == 'true',
            secret_key=os.getenv('WEB_SECRET_KEY', 'your-secret-key-change-in-production')
        )
        return SystemConfig(
            kafka=kafka_config,
            stock=stock_config,
            web=web_config,
            log_level=os.getenv('LOG_LEVEL', 'INFO')
        )

    @property
    def config(self) -> SystemConfig:
        """Get the current configuration"""
        if self._config is None:
            self._config = self._load_config()
        return self._config

    def reload(self):
        """Reload configuration from environment"""
        self._config = self._load_config()


# Global configuration instance
config = ConfigManager().config
