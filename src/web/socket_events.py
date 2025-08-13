"""
SocketIO events for real-time communication.
"""

from flask_socketio import SocketIO, emit
from src.utils.logger import get_logger

# Create SocketIO instance
socketio = SocketIO(cors_allowed_origins="*")
logger = get_logger(__name__)


@socketio.on('connect')
def handle_connect():
    """Handle client connection"""
    logger.info('Client connected')
    emit('status', {'message': 'Connected to server'})


@socketio.on('disconnect')
def handle_disconnect():
    """Handle client disconnection"""
    logger.info('Client disconnected')


@socketio.on('join')
def handle_join(data):
    """Handle client joining a room"""
    room = data.get('room', 'default')
    logger.info(f'Client joined room: {room}')
    emit('status', {'message': f'Joined room: {room}'}, room=room)


@socketio.on('leave')
def handle_leave(data):
    """Handle client leaving a room"""
    room = data.get('room', 'default')
    logger.info(f'Client left room: {room}')
    emit('status', {'message': f'Left room: {room}'}, room=room) 