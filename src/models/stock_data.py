"""
Data models for stock market data using Pydantic for validation.
"""

from datetime import datetime
from typing import Optional
from pydantic import BaseModel, Field, validator


class StockData(BaseModel):
    """Stock data model with validation"""

    symbol: str = Field(..., description="Stock ticker symbol")
    price: float = Field(..., gt=0, description="Current stock price")
    volume: int = Field(..., ge=0, description="Trading volume")
    price_change: float = Field(..., description="Percentage price change from open")
    open_price: float = Field(..., gt=0, description="Opening price")
    high: float = Field(..., gt=0, description="Day's high price")
    low: float = Field(..., gt=0, description="Day's low price")
    timestamp: datetime = Field(
        default_factory=datetime.now, description="Data timestamp"
    )
    company_name: str = Field(..., description="Company name")
    market_cap: Optional[int] = Field(None, ge=0, description="Market capitalization")
    pe_ratio: Optional[float] = Field(None, description="Price-to-earnings ratio")

    @validator("high")
    def high_must_be_greater_than_low(cls, v, values):
        if "low" in values and v < values["low"]:
            raise ValueError("High price must be greater than or equal to low price")
        return v

    @validator("price")
    def price_must_be_within_range(cls, v, values):
        if "high" in values and "low" in values:
            if v > values["high"] or v < values["low"]:
                raise ValueError("Price must be within high-low range")
        return v

    class Config:
        json_encoders = {datetime: lambda v: v.isoformat()}


class StockAlert(BaseModel):
    """Stock alert model"""

    type: str = Field(..., description="Alert type (price_alert, volume_alert)")
    symbol: str = Field(..., description="Stock symbol")
    message: str = Field(..., description="Alert message")
    current_price: Optional[float] = Field(None, gt=0, description="Current price")
    price_change: Optional[float] = Field(None, description="Price change percentage")
    current_volume: Optional[int] = Field(None, ge=0, description="Current volume")
    volume_change: Optional[float] = Field(None, description="Volume change ratio")
    timestamp: datetime = Field(
        default_factory=datetime.now, description="Alert timestamp"
    )

    @validator("type")
    def validate_alert_type(cls, v):
        allowed_types = ["price_alert", "volume_alert"]
        if v not in allowed_types:
            raise ValueError(f"Alert type must be one of: {allowed_types}")
        return v

    class Config:
        json_encoders = {datetime: lambda v: v.isoformat()}


class SystemHealth(BaseModel):
    """System health status model"""

    status: str = Field(..., description="System status")
    timestamp: datetime = Field(
        default_factory=datetime.now, description="Health check timestamp"
    )
    stock_count: int = Field(..., ge=0, description="Number of stocks being tracked")
    alert_count: int = Field(..., ge=0, description="Number of active alerts")
    kafka_connected: bool = Field(..., description="Kafka connection status")
    producer_status: str = Field(..., description="Producer status")
    consumer_status: str = Field(..., description="Consumer status")

    class Config:
        json_encoders = {datetime: lambda v: v.isoformat()}
