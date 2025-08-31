"""
Logging utilities for the ETL pipeline.
"""

import logging
import logging.handlers
import os
from pathlib import Path
from typing import Dict, Any
import sys


class ETLLogger:
    """Custom logger for ETL pipeline with file rotation and formatting."""
    
    def __init__(self, config: Dict[str, Any]):
        """
        Initialize the logger with configuration.
        
        Args:
            config: Dictionary containing logging configuration
        """
        self.config = config
        self._setup_logger()
    
    def _setup_logger(self) -> None:
        """Setup logger with file rotation and console output."""
        
        # Create logs directory if it doesn't exist
        log_dir = Path(self.config['file_path']).parent
        log_dir.mkdir(parents=True, exist_ok=True)
        
        # Configure root logger
        logger = logging.getLogger('etl_pipeline')
        logger.setLevel(getattr(logging, self.config['level'].upper()))
        
        # Clear any existing handlers
        logger.handlers.clear()
        
        # Create formatter
        formatter = logging.Formatter(
            fmt=self.config['format'],
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        
        # File handler with rotation
        file_handler = logging.handlers.RotatingFileHandler(
            filename=self.config['file_path'],
            maxBytes=self.config['max_file_size_mb'] * 1024 * 1024,
            backupCount=self.config['backup_count'],
            encoding='utf-8'
        )
        file_handler.setFormatter(formatter)
        file_handler.setLevel(getattr(logging, self.config['level'].upper()))
        
        # Console handler
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(formatter)
        console_handler.setLevel(logging.INFO)
        
        # Add handlers to logger
        logger.addHandler(file_handler)
        logger.addHandler(console_handler)
        
        # Prevent propagation to root logger
        logger.propagate = False
    
    @staticmethod
    def get_logger(name: str = 'etl_pipeline') -> logging.Logger:
        """
        Get logger instance.
        
        Args:
            name: Logger name
            
        Returns:
            Logger instance
        """
        return logging.getLogger(name)


def log_execution_time(func):
    """
    Decorator to log function execution time.
    
    Args:
        func: Function to decorate
        
    Returns:
        Decorated function
    """
    import time
    from functools import wraps
    
    @wraps(func)
    def wrapper(*args, **kwargs):
        logger = ETLLogger.get_logger()
        start_time = time.time()
        
        try:
            logger.info(f"Starting execution: {func.__name__}")
            result = func(*args, **kwargs)
            execution_time = time.time() - start_time
            logger.info(f"Completed {func.__name__} in {execution_time:.2f} seconds")
            return result
            
        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(f"Failed {func.__name__} after {execution_time:.2f} seconds: {str(e)}")
            raise
            
    return wrapper


def log_data_info(df, stage_name: str) -> None:
    """
    Log information about DataFrame.
    
    Args:
        df: Pandas DataFrame
        stage_name: Name of the processing stage
    """
    logger = ETLLogger.get_logger()
    
    logger.info(f"=== {stage_name} Data Info ===")
    logger.info(f"Shape: {df.shape}")
    logger.info(f"Memory usage: {df.memory_usage(deep=True).sum() / 1024**2:.2f} MB")
    logger.info(f"Null values: {df.isnull().sum().sum()}")
    logger.info(f"Duplicate rows: {df.duplicated().sum()}")
    
    # Log data types
    dtype_info = df.dtypes.value_counts()
    logger.info(f"Data types: {dict(dtype_info)}")


class ProgressLogger:
    """Context manager for logging progress of long-running operations."""
    
    def __init__(self, operation_name: str, total_items: int = None):
        """
        Initialize progress logger.
        
        Args:
            operation_name: Name of the operation
            total_items: Total number of items to process
        """
        self.operation_name = operation_name
        self.total_items = total_items
        self.processed_items = 0
        self.logger = ETLLogger.get_logger()
        self.start_time = None
    
    def __enter__(self):
        """Start progress logging."""
        import time
        self.start_time = time.time()
        self.logger.info(f"Starting {self.operation_name}")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """End progress logging."""
        import time
        elapsed_time = time.time() - self.start_time
        
        if exc_type is None:
            self.logger.info(
                f"Completed {self.operation_name} - "
                f"Processed {self.processed_items} items in {elapsed_time:.2f} seconds"
            )
        else:
            self.logger.error(
                f"Failed {self.operation_name} after {elapsed_time:.2f} seconds: "
                f"{exc_val}"
            )
    
    def update(self, items_processed: int = 1) -> None:
        """
        Update progress.
        
        Args:
            items_processed: Number of items processed since last update
        """
        self.processed_items += items_processed
        
        if self.total_items and self.processed_items % max(1, self.total_items // 10) == 0:
            progress = (self.processed_items / self.total_items) * 100
            self.logger.info(f"{self.operation_name} progress: {progress:.1f}%")