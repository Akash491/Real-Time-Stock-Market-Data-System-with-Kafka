# Real-Time Stock Market Data System with Kafka

A comprehensive real-time stock market data system built with clean architecture principles, using Apache Kafka for data streaming, featuring live stock data fetching, alerting, and a beautiful web dashboard.

## 🏗️ Architecture Overview

This project follows **Clean Architecture** principles with proper separation of concerns and design patterns:

```
┌─────────────────────────────────────────────────────────────┐
│                        Presentation Layer                   │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────┐  │
│  │   Web Dashboard │  │   REST API      │  │  WebSocket  │  │
│  │   (Flask)       │  │   (Blueprints)  │  │  (SocketIO) │  │
│  └─────────────────┘  └─────────────────┘  └─────────────┘  │
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                        Application Layer                    │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────┐  │
│  │   Producers     │  │   Consumers     │  │   Services  │  │
│  │   (Strategy)    │  │   (Observer)    │  │   (Factory) │  │
│  └─────────────────┘  └─────────────────┘  └─────────────┘  │
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                        Domain Layer                         │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────┐  │
│  │   Models        │  │   Entities      │  │   Value     │  │
│  │   (Pydantic)    │  │   (Data)        │  │   Objects   │  │
│  └─────────────────┘  └─────────────────┘  └─────────────┘  │
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                    Infrastructure Layer                      │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────┐  │
│  │   Kafka         │  │   Configuration │  │   Logging   │  │
│  │   (Colima)      │  │   (Singleton)   │  │   (Factory) │  │
│  └─────────────────┘  └─────────────────┘  └─────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

## 🎯 Design Patterns Used

- **Factory Pattern**: Application factory, logger factory
- **Singleton Pattern**: Configuration management
- **Strategy Pattern**: Data fetching strategies
- **Observer Pattern**: Message handling in consumers
- **Template Method Pattern**: Base producer/consumer classes
- **Repository Pattern**: Data access abstraction

## 🚀 Features

- **Real-time Stock Data**: Fetches live stock data from Yahoo Finance API with intelligent rate limiting
- **Kafka Streaming**: Uses Apache Kafka for reliable data streaming and processing
- **Smart Alerts**: Automatic detection of price changes and volume spikes
- **Web Dashboard**: Beautiful, responsive web interface with real-time updates
- **Colima Integration**: Uses Colima instead of Docker for containerization on macOS
- **Clean Architecture**: Proper separation of concerns and maintainable code
- **Type Safety**: Full type hints and Pydantic validation
- **Rate Limiting**: Exponential backoff and intelligent throttling to avoid API limits
- **Testing**: Comprehensive test suite with pytest
- **Development Tools**: Black, flake8, mypy for code quality
- **Consolidated Dependencies**: Single requirements.txt with all dependencies including Spark/Delta Lake

## 📁 Project Structure

```
Stock_market_realtime_data/
├── src/                          # Source code (Clean Architecture)
│   ├── config/                   # Configuration layer
│   │   ├── __init__.py
│   │   └── settings.py          # Singleton config manager
│   ├── models/                   # Domain models
│   │   ├── __init__.py
│   │   └── stock_data.py        # Pydantic models
│   ├── producers/                # Application layer - Producers
│   │   ├── __init__.py
│   │   ├── base_producer.py     # Template Method pattern
│   │   └── stock_producer.py    # Strategy pattern
│   ├── consumers/                # Application layer - Consumers
│   │   ├── __init__.py
│   │   └── base_consumer.py     # Observer pattern
│   ├── web/                      # Presentation layer
│   │   ├── __init__.py
│   │   └── app.py               # Factory pattern
│   └── utils/                    # Infrastructure utilities
│       ├── __init__.py
│       └── logger.py            # Factory pattern
├── tests/                        # Test suite
├── docs/                         # Documentation
├── scripts/                      # Utility scripts
├── logs/                         # Application logs
├── templates/                    # Web templates
├── main.py                       # Application entry point
├── pyproject.toml               # Modern Python project config
├── Makefile                     # Development tasks
├── requirements.txt             # All dependencies (including Spark/Delta Lake)
├── docker-compose.yml           # Kafka infrastructure
├── setup_colima.sh              # Colima setup
└── README.md                    # This file
```

## 🛠️ Prerequisites

- macOS (for Colima)
- Python 3.8+
- Colima: `brew install colima`
- Docker CLI: `brew install docker`

## 📦 Installation

### Quick Start
```bash
# Clone and setup
git clone <repository-url>
cd Stock_market_realtime_data

# Install dependencies
make install-dev

# Setup Kafka infrastructure
make setup-kafka

# Run the system
make quick-start
```

### Manual Installation

1. **Install Python dependencies**:
   ```bash
   # All dependencies (including Spark/Delta Lake for Medallion Architecture)
   pip install -r requirements.txt
   
   # Or use make commands
   make install
   make install-dev
   ```

2. **Setup Kafka infrastructure**:
   ```bash
   make setup-kafka
   ```

## 🚀 Usage

### Running Individual Components

```bash
# Run stock data producer
make run-producer

# Run web dashboard
make run-web

# Run consumer (when implemented)
make run-consumer

# Run all components
make run-all
```

### Using the Main Application

```bash
# Run specific component
python main.py --component producer
python main.py --component web
python main.py --component consumer

# Run with custom config
python main.py --component producer --config custom.env
```

### Development Workflow

```bash
# Format code
make format

# Run linting
make lint

# Run type checking
make type-check

# Run tests
make test

# Clean up
make clean
```

## 🌐 Access Points

- **Web Dashboard**: http://localhost:5000
- **Kafka UI**: http://localhost:8080
- **Kafka Broker**: localhost:9092
- **Zookeeper**: localhost:2181

## ⚙️ Configuration

### Environment Variables

Create a `.env` file to override defaults:

```env
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
STOCK_DATA_TOPIC=stock-data
STOCK_ALERTS_TOPIC=stock-alerts
KAFKA_GROUP_ID=stock-data-consumer

# Stock Configuration
STOCK_SYMBOLS=AAPL,GOOGL,MSFT,AMZN,TSLA
REFRESH_INTERVAL=60
PRICE_CHANGE_THRESHOLD=2.0
VOLUME_SPIKE_THRESHOLD=1.5

# Web Configuration
WEB_HOST=0.0.0.0
WEB_PORT=5000
WEB_DEBUG=false
WEB_SECRET_KEY=your-secret-key-change-in-production

# Logging
LOG_LEVEL=INFO
```

### Configuration Management

The system uses a **Singleton pattern** for configuration management:

```python
from src.config.settings import config

# Access configuration
kafka_servers = config.kafka.bootstrap_servers
stock_symbols = config.stock.symbols
web_port = config.web.port
```

### Rate Limiting

The system implements intelligent rate limiting to avoid Yahoo Finance API restrictions:

- **Minimum Request Interval**: 2 seconds between requests
- **Exponential Backoff**: Automatic backoff on rate limit errors (429)
- **Request Jitter**: Random delays to avoid synchronized requests
- **Conservative Limits**: Maximum 20 requests per minute
- **Error Recovery**: Automatic retry with increasing delays

**Conservative Settings (Recommended)**:
```env
STOCK_SYMBOLS=AAPL,GOOGL,MSFT,AMZN,TSLA
REFRESH_INTERVAL=60
```

**Testing Rate Limiting**:
```bash
# Test rate limiting functionality
python test_rate_limiting.py

# Run producer with conservative settings
python run_producer_conservative.py
```

## 📊 Data Models

### Stock Data Model

```python
from src.models.stock_data import StockData

# Validated stock data
stock_data = StockData(
    symbol="AAPL",
    price=150.25,
    volume=1000000,
    price_change=2.5,
    # ... other fields
)
```

### Alert Model

```python
from src.models.stock_data import StockAlert

# Stock alerts
alert = StockAlert(
    type="price_alert",
    symbol="AAPL",
    message="Significant price change: 2.5%",
    current_price=150.25,
    price_change=2.5
)
```

## 🔧 Development

### Code Quality

The project includes comprehensive development tools:

- **Black**: Code formatting
- **Flake8**: Linting
- **MyPy**: Type checking
- **Pytest**: Testing
- **Pre-commit**: Git hooks

### Testing

```bash
# Run all tests
make test

# Run with coverage
pytest --cov=src --cov-report=html

# Run specific test categories
pytest -m unit
pytest -m integration
pytest -m "not slow"
```

### Adding New Features

1. **Follow Clean Architecture**:
   - Domain models in `src/models/`
   - Business logic in `src/producers/` or `src/consumers/`
   - Presentation in `src/web/`
   - Configuration in `src/config/`

2. **Use Design Patterns**:
   - Factory for object creation
   - Strategy for algorithms
   - Observer for event handling
   - Template Method for base classes

3. **Add Tests**:
   - Unit tests in `tests/unit/`
   - Integration tests in `tests/integration/`
   - Use pytest fixtures and mocking

## 🔄 Scaling

### Horizontal Scaling

- **Multiple Producers**: Each handles different stock symbols
- **Multiple Consumers**: Use different consumer group IDs
- **Load Balancing**: Add load balancers for web dashboard
- **Kafka Clusters**: Use external Kafka cluster

### Vertical Scaling

- **Resource Allocation**: Increase Colima resources
- **Caching**: Add Redis for data caching
- **Database**: Add PostgreSQL for data persistence

## 📈 Monitoring

### Application Metrics

- **Health Checks**: `/api/health` endpoint
- **Logging**: Structured logging with different levels
- **Performance**: Built-in timing and metrics

### Kafka Metrics

- **Kafka UI**: http://localhost:8080
- **Topic Monitoring**: Message rates, lag, partitions
- **Consumer Groups**: Offset management

## 🛑 Stopping the System

```bash
# Graceful shutdown
Ctrl+C

# Stop Kafka infrastructure
make stop-kafka

# Clean up everything
./cleanup.sh
```

## 🤝 Contributing

1. **Fork the repository**
2. **Create a feature branch**: `git checkout -b feature/amazing-feature`
3. **Follow coding standards**:
   ```bash
   make format
   make lint
   make type-check
   ```
4. **Add tests** for new functionality
5. **Commit changes**: `git commit -m 'Add amazing feature'`
6. **Push to branch**: `git push origin feature/amazing-feature`
7. **Open a Pull Request**

### Development Guidelines

- Follow **Clean Architecture** principles
- Use **design patterns** appropriately
- Write **comprehensive tests**
- Maintain **type safety**
- Follow **PEP 8** style guidelines
- Add **documentation** for new features

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- **Clean Architecture** by Robert C. Martin
- **Design Patterns** by Gang of Four
- **Apache Kafka** for streaming infrastructure
- **Yahoo Finance** for stock data
- **Flask** and **Socket.IO** for web interface
- **Colima** for containerization on macOS

## 📞 Support

For issues and questions:

1. **Check the troubleshooting section**
2. **Review application logs**: `make logs`
3. **Check Kafka UI**: http://localhost:8080
4. **Run tests**: `make test`
5. **Open an issue** on GitHub

---

**Happy Trading! 📈** 