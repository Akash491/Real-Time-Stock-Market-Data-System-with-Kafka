"""
Flask routes using Blueprint pattern.
"""

from flask import Blueprint, jsonify, render_template
from src.config.settings import config
from src.models.stock_data import SystemHealth

# Main blueprint for web pages
main_bp = Blueprint('main', __name__)

# API blueprint for REST endpoints
api_bp = Blueprint('api', __name__)


@main_bp.route('/')
def index():
    """Main dashboard page"""
    return render_template('dashboard.html')


@api_bp.route('/health')
def health_check():
    """Health check endpoint"""
    return jsonify(SystemHealth(
        status='healthy',
        stock_count=0,  # Will be updated by actual data
        alert_count=0,  # Will be updated by actual data
        kafka_connected=True,  # Will be updated by actual status
        producer_status='stopped',
        consumer_status='stopped'
    ).dict())


@api_bp.route('/stock-data')
def get_stock_data():
    """API endpoint to get current stock data"""
    # Placeholder - will be implemented with actual data
    return jsonify([])


@api_bp.route('/alerts')
def get_alerts():
    """API endpoint to get recent alerts"""
    # Placeholder - will be implemented with actual data
    return jsonify([]) 