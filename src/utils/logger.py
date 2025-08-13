"""
Centralized logging utility using Factory pattern.
"""

import logging
import sys
from typing import Optional
from src.config.settings import config


class LoggerFactory:
    """Factory for creating configured loggers"""

    _loggers = {}

    @classmethod
    def get_logger(cls, name: str, level: Optional[str] = None) -> logging.Logger:
        """Get or create a logger with the specified configuration"""

        if name in cls._loggers:
            return cls._loggers[name]

        # Create logger
        logger = logging.getLogger(name)

        # Set level
        log_level = level or config.log_level
        logger.setLevel(getattr(logging, log_level.upper()))

        # Create formatter
        formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        # Create console handler
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.DEBUG)
        console_handler.setFormatter(formatter)

        # Create file handler
        file_handler = logging.FileHandler(f"logs/{name}.log")
        file_handler.setLevel(logging.INFO)
        file_handler.setFormatter(formatter)

        # Add handlers
        logger.addHandler(console_handler)
        logger.addHandler(file_handler)

        # Prevent propagation to root logger
        logger.propagate = False

        # Store logger
        cls._loggers[name] = logger

        return logger


def get_logger(name: str) -> logging.Logger:
    """Convenience function to get a logger"""
    return LoggerFactory.get_logger(name)
