"""
Flask application using Factory pattern and Blueprint structure.
"""

from flask import Flask
from flask_socketio import SocketIO
from src.config.settings import config
from src.web.routes import api_bp, main_bp
from src.web.socket_events import socketio
from src.web.kafka_consumer import web_consumer


def create_app() -> Flask:
    """Application factory pattern"""
    app = Flask(__name__)

    # Configuration
    app.config["SECRET_KEY"] = config.web.secret_key
    app.config["DEBUG"] = config.web.debug

    # Register blueprints
    app.register_blueprint(main_bp)
    app.register_blueprint(api_bp, url_prefix="/api")

    # Initialize SocketIO
    socketio.init_app(app, cors_allowed_origins="*")

    return app


def run_app():
    """Run the Flask application"""
    app = create_app()
    
    # Start the Kafka consumer for real-time updates
    try:
        web_consumer.start()
        print("✅ Web Kafka consumer started successfully")
    except Exception as e:
        print(f"❌ Failed to start web Kafka consumer: {e}")
        print("⚠️  Web dashboard will run without real-time updates")
    
    socketio.run(
        app, host=config.web.host, port=config.web.port, debug=config.web.debug
    )
