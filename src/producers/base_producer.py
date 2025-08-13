"""
Base producer class using Template Method pattern.
"""

import json
import time
from abc import ABC, abstractmethod
from typing import Any, Dict
from datetime import datetime
from kafka import KafkaProducer
from src.config.settings import config
from src.utils.logger import get_logger


class DateTimeEncoder(json.JSONEncoder):
    """Custom JSON encoder for datetime objects"""
    
    def default(self, obj):
        if isinstance(obj, datetime):
            return obj.isoformat()
        return super().default(obj)


class BaseProducer(ABC):
    """Base producer class with common Kafka functionality"""

    def __init__(self, topic: str):
        self.topic = topic
        self.logger = get_logger(f"{self.__class__.__name__}")
        self.producer = self._create_producer()

    def _create_producer(self) -> KafkaProducer:
        """Create Kafka producer with configuration"""
        try:
            producer = KafkaProducer(
                bootstrap_servers=config.kafka.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, cls=DateTimeEncoder).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                retries=3,
                acks="all",
            )
            self.logger.info(f"Producer created for topic: {self.topic}")
            return producer
        except Exception as e:
            self.logger.error(f"Failed to create producer: {str(e)}")
            raise

    @abstractmethod
    def generate_data(self) -> Dict[str, Any]:
        """Generate data to be published - must be implemented by subclasses"""
        pass

    def publish(self, data: Dict[str, Any], key: str = None) -> bool:
        """Publish data to Kafka topic"""
        try:
            future = self.producer.send(self.topic, key=key, value=data)
            future.get(timeout=10)
            self.logger.debug(f"Published data to {self.topic}: {key or 'no-key'}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to publish data: {str(e)}")
            return False

    def run(self, interval: int = None):
        """Main run loop using Template Method pattern"""
        actual_interval = interval or config.stock.refresh_interval
        self.logger.info(f"Starting {self.__class__.__name__} for topic: {self.topic}")

        while True:
            try:
                data = self.generate_data()
                if data:
                    self.publish(data)
                time.sleep(actual_interval)
            except KeyboardInterrupt:
                self.logger.info("Received interrupt signal, shutting down...")
                break
            except Exception as e:
                self.logger.error(f"Error in main loop: {str(e)}")
                time.sleep(actual_interval)

        self.close()

    def close(self):
        """Close the producer"""
        if self.producer:
            self.producer.close()
            self.logger.info("Producer closed")
