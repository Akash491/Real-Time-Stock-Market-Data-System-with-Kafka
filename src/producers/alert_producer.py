"""
Alert producer for publishing stock alerts to Kafka.
"""

from typing import Dict, Any
from src.producers.base_producer import BaseProducer
from src.models.stock_data import StockAlert


class AlertProducer(BaseProducer):
    """Concrete alert producer implementation"""
    
    def __init__(self):
        super().__init__("stock-alerts")
    
    def generate_data(self) -> Dict[str, Any]:
        """Generate alert data - not used in this implementation"""
        # This method is required by the abstract base class
        # but alerts are generated externally and passed to publish()
        return {}
    
    def publish_alert(self, alert: StockAlert) -> bool:
        """Publish a stock alert to Kafka"""
        return self.publish(alert.dict(), alert.symbol) 