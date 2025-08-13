"""
Kafka consumer for web dashboard that broadcasts messages via SocketIO.
"""

import json
import threading
from typing import Dict, Any
from kafka import KafkaConsumer
from src.config.settings import config
from src.utils.logger import get_logger
from src.web.socket_events import socketio


class WebKafkaConsumer:
    """Kafka consumer that broadcasts messages to web clients via SocketIO"""

    def __init__(self):
        self.logger = get_logger(__name__)
        self.consumer = None
        self.running = False
        self.thread = None

    def _create_consumer(self) -> KafkaConsumer:
        """Create Kafka consumer for web dashboard"""
        try:
            consumer = KafkaConsumer(
                config.kafka.stock_data_topic,
                bootstrap_servers=config.kafka.bootstrap_servers,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                key_deserializer=lambda x: x.decode('utf-8') if x else None,
                auto_offset_reset='latest',  # Only get new messages
                enable_auto_commit=True,
                group_id='web-dashboard-consumer'
            )
            self.logger.info("Web Kafka consumer created")
            return consumer
        except Exception as e:
            self.logger.error(f"Failed to create web consumer: {str(e)}")
            raise

    def _consume_messages(self):
        """Consume messages from Kafka and broadcast to web clients"""
        if not self.consumer:
            self.logger.error("Consumer not initialized")
            return
            
        try:
            for message in self.consumer:
                if not self.running:
                    break
                
                try:
                    data = message.value
                    
                    # Broadcast stock data to web clients
                    socketio.emit('stock_data', data)
                    self.logger.debug(f"Broadcasted stock data: {data.get('symbol', 'unknown')}")
                        
                except Exception as e:
                    self.logger.error(f"Error processing message: {str(e)}")
                    
        except Exception as e:
            self.logger.error(f"Error in consumer loop: {str(e)}")
        finally:
            if self.consumer:
                self.consumer.close()

    def start(self):
        """Start the Kafka consumer in a separate thread"""
        if self.running:
            self.logger.warning("Consumer is already running")
            return
        
        try:
            self.consumer = self._create_consumer()
            self.running = True
            self.thread = threading.Thread(target=self._consume_messages, daemon=True)
            self.thread.start()
            self.logger.info("Web Kafka consumer started")
        except Exception as e:
            self.logger.error(f"Failed to start web consumer: {str(e)}")
            raise

    def stop(self):
        """Stop the Kafka consumer"""
        self.running = False
        if self.consumer:
            self.consumer.close()
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=5)
        self.logger.info("Web Kafka consumer stopped")

    def is_running(self) -> bool:
        """Check if consumer is running"""
        return bool(self.running and self.thread and self.thread.is_alive())


# Global instance
web_consumer = WebKafkaConsumer() 