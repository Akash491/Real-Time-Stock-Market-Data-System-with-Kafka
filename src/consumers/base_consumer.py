"""
Base consumer class using Observer pattern.
"""

import json
from abc import ABC, abstractmethod
from typing import Any, Dict, List
from kafka import KafkaConsumer
from src.config.settings import config
from src.utils.logger import get_logger


class MessageHandler(ABC):
    """Abstract message handler interface"""

    @abstractmethod
    def handle_message(self, message: Dict[str, Any]) -> None:
        """Handle a message - must be implemented by subclasses"""
        pass


class BaseConsumer:
    """Base consumer class with Observer pattern for message handling"""

    def __init__(self, topics: List[str], group_id: str = None):
        self.topics = topics
        self.group_id = group_id or config.kafka.group_id
        self.logger = get_logger(f"{self.__class__.__name__}")
        self.consumer = self._create_consumer()
        self.handlers: List[MessageHandler] = []

    def _create_consumer(self) -> KafkaConsumer:
        """Create Kafka consumer with configuration"""
        try:
            consumer = KafkaConsumer(
                *self.topics,
                bootstrap_servers=config.kafka.bootstrap_servers,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                key_deserializer=lambda x: x.decode('utf-8') if x else None,
                auto_offset_reset=config.kafka.auto_offset_reset,
                enable_auto_commit=config.kafka.enable_auto_commit,
                group_id=self.group_id
            )
            self.logger.info(f"Consumer created for topics: {self.topics}")
            return consumer
        except Exception as e:
            self.logger.error(f"Failed to create consumer: {str(e)}")
            raise

    def add_handler(self, handler: MessageHandler) -> None:
        """Add a message handler (Observer pattern)"""
        self.handlers.append(handler)
        self.logger.info(f"Added handler: {handler.__class__.__name__}")

    def remove_handler(self, handler: MessageHandler) -> None:
        """Remove a message handler"""
        if handler in self.handlers:
            self.handlers.remove(handler)
            self.logger.info(f"Removed handler: {handler.__class__.__name__}")

    def _notify_handlers(self, message: Dict[str, Any]) -> None:
        """Notify all handlers of a new message (Observer pattern)"""
        for handler in self.handlers:
            try:
                handler.handle_message(message)
            except Exception as e:
                self.logger.error(
                    f"Handler {handler.__class__.__name__} failed: {str(e)}"
                )

    def run(self):
        """Main consumption loop"""
        self.logger.info(
            f"Starting {self.__class__.__name__} for topics: {self.topics}"
        )
        try:
            for message in self.consumer:
                try:
                    self._notify_handlers(message.value)
                    self.logger.debug(f"Processed message from {message.topic}")
                except Exception as e:
                    self.logger.error(f"Error processing message: {str(e)}")
        except KeyboardInterrupt:
            self.logger.info("Received interrupt signal, shutting down...")
        except Exception as e:
            self.logger.error(f"Error in consumer loop: {str(e)}")
        finally:
            self.close()

    def close(self):
        """Close the consumer"""
        if self.consumer:
            self.consumer.close()
            self.logger.info("Consumer closed")
