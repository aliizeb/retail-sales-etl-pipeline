"""
Configuration management utilities for the ETL pipeline.
"""

import os
import yaml
from pathlib import Path
from typing import Dict, Any, Optional
import re
from dataclasses import dataclass


@dataclass
class DatabaseConfig:
    """Database configuration dataclass."""
    type: str
    sqlite_path: Optional[str] = None
    sqlite_table: Optional[str] = None
    pg_host: Optional[str] = None
    pg_port: Optional[int] = None
    pg_database: Optional[str] = None
    pg_username: Optional[str] = None
    pg_password: Optional[str] = None
    pg_table: Optional[str] = None


@dataclass
class DataSourceConfig:
    """Data source configuration dataclass."""
    input_file: str
    sheet_name: Optional[str] = None


@dataclass
class ProcessingConfig:
    """Data processing configuration dataclass."""
    chunk_size: int = 10000
    date_format: str = "%Y-%m-%d"
    remove_duplicates: bool = True
    handle_outliers: bool = True
    outlier_method: str = "iqr"


class ConfigManager:
    """Configuration manager for ETL pipeline."""
    
    def __init__(self, config_path: str = "config/config.yaml"):
        """
        Initialize configuration manager.
        
        Args:
            config_path: Path to configuration file
        """
        self.config_path = Path(config_path)
        self._config = self._load_config()
        self._substitute_env_vars()
    
    def _load_config(self) -> Dict[str, Any]:
        """
        Load configuration from YAML file.
        
        Returns:
            Configuration dictionary
            
        Raises:
            FileNotFoundError: If configuration file doesn't exist
            yaml.YAMLError: If YAML is invalid
        """
        if not self.config_path.exists():
            raise FileNotFoundError(f"Configuration file not found: {self.config_path}")
        
        try:
            with open(self.config_path, 'r', encoding='utf-8') as file:
                config = yaml.safe_load(file)
                if config is None:
                    raise ValueError("Configuration file is empty")
                return config
        except yaml.YAMLError as e:
            raise yaml.YAMLError(f"Error parsing YAML configuration: {e}")
    
    def _substitute_env_vars(self) -> None:
        """Substitute environment variables in configuration values."""
        self._config = self._recursive_env_substitution(self._config)
    
    def _recursive_env_substitution(self, obj: Any) -> Any:
        """
        Recursively substitute environment variables in configuration.
        
        Args:
            obj: Configuration object (dict, list, str, etc.)
            
        Returns:
            Object with environment variables substituted
        """
        if isinstance(obj, dict):
            return {key: self._recursive_env_substitution(value) for key, value in obj.items()}
        elif isinstance(obj, list):
            return [self._recursive_env_substitution(item) for item in obj]
        elif isinstance(obj, str):
            return self._substitute_env_var(obj)
        else:
            return obj
    
    def _substitute_env_var(self, value: str) -> str:
        """
        Substitute environment variables in string value.
        
        Args:
            value: String value potentially containing environment variables
            
        Returns:
            String with environment variables substituted
        """
        # Pattern to match ${VAR_NAME} or ${VAR_NAME:default_value}
        pattern = r'\$\{([^}]+)\}'
        
        def replacer(match):
            var_expr = match.group(1)
            if ':' in var_expr:
                var_name, default_value = var_expr.split(':', 1)
            else:
                var_name, default_value = var_expr, ''
            
            return os.getenv(var_name.strip(), default_value)
        
        return re.sub(pattern, replacer, value)
    
    @property
    def config(self) -> Dict[str, Any]:
        """Get the full configuration dictionary."""
        return self._config
    
    def get(self, key_path: str, default: Any = None) -> Any:
        """
        Get configuration value using dot notation.
        
        Args:
            key_path: Dot-separated key path (e.g., 'database.sqlite.path')
            default: Default value if key not found
            
        Returns:
            Configuration value or default
            
        Example:
            >>> config.get('database.type')
            'sqlite'
            >>> config.get('database.postgresql.port', 5432)
            5432
        """
        keys = key_path.split('.')
        value = self._config
        
        try:
            for key in keys:
                value = value[key]
            return value
        except (KeyError, TypeError):
            return default
    
    def get_database_config(self) -> DatabaseConfig:
        """
        Get database configuration as dataclass.
        
        Returns:
            DatabaseConfig instance
        """
        db_config = self.get('database', {})
        db_type = db_config.get('type', 'sqlite')
        
        if db_type == 'sqlite':
            sqlite_config = db_config.get('sqlite', {})
            return DatabaseConfig(
                type='sqlite',
                sqlite_path=sqlite_config.get('path', 'data/processed/retail_sales.db'),
                sqlite_table=sqlite_config.get('table_name', 'sales_transactions')
            )
        elif db_type == 'postgresql':
            pg_config = db_config.get('postgresql', {})
            return DatabaseConfig(
                type='postgresql',
                pg_host=pg_config.get('host', 'localhost'),
                pg_port=pg_config.get('port', 5432),
                pg_database=pg_config.get('database', 'retail_etl'),
                pg_username=pg_config.get('username', 'postgres'),
                pg_password=pg_config.get('password', ''),
                pg_table=pg_config.get('table_name', 'sales_transactions')
            )
        else:
            raise ValueError(f"Unsupported database type: {db_type}")
    
    def get_data_source_config(self) -> DataSourceConfig:
        """
        Get data source configuration as dataclass.
        
        Returns:
            DataSourceConfig instance
        """
        source_config = self.get('data_sources', {})
        return DataSourceConfig(
            input_file=source_config.get('input_file', 'data/raw/retail_sales_data.xlsx'),
            sheet_name=source_config.get('sheet_name')
        )
    
    def get_processing_config(self) -> ProcessingConfig:
        """
        Get processing configuration as dataclass.
        
        Returns:
            ProcessingConfig instance
        """
        proc_config = self.get('processing', {})
        return ProcessingConfig(
            chunk_size=proc_config.get('chunk_size', 10000),
            date_format=proc_config.get('date_format', "%Y-%m-%d"),
            remove_duplicates=proc_config.get('remove_duplicates', True),
            handle_outliers=proc_config.get('handle_outliers', True),
            outlier_method=proc_config.get('outlier_method', 'iqr')
        )
    
    def validate_config(self) -> bool:
        """
        Validate configuration for required fields and correct types.
        
        Returns:
            True if configuration is valid
            
        Raises:
            ValueError: If configuration is invalid
        """
        required_sections = ['data_sources', 'database', 'logging']
        
        for section in required_sections:
            if section not in self._config:
                raise ValueError(f"Missing required configuration section: {section}")
        
        # Validate database configuration
        db_config = self.get_database_config()
        if db_config.type not in ['sqlite', 'postgresql']:
            raise ValueError(f"Invalid database type: {db_config.type}")
        
        # Validate input file exists (if it's a local path)
        data_source = self.get_data_source_config()
        if not data_source.input_file.startswith('http'):
            input_path = Path(data_source.input_file)
            if not input_path.exists():
                print(f"Warning: Input file does not exist: {input_path}")
        
        return True
    
    def update_config(self, key_path: str, value: Any) -> None:
        """
        Update configuration value using dot notation.
        
        Args:
            key_path: Dot-separated key path
            value: New value
        """
        keys = key_path.split('.')
        config = self._config
        
        # Navigate to the parent of the target key
        for key in keys[:-1]:
            if key not in config:
                config[key] = {}
            config = config[key]
        
        # Set the value
        config[keys[-1]] = value
    
    def save_config(self, output_path: Optional[str] = None) -> None:
        """
        Save configuration to YAML file.
        
        Args:
            output_path: Output file path (defaults to original config path)
        """
        output_path = output_path or self.config_path
        
        with open(output_path, 'w', encoding='utf-8') as file:
            yaml.dump(self._config, file, default_flow_style=False, indent=2)


# Global configuration instance
_config_manager = None


def get_config() -> ConfigManager:
    """
    Get global configuration manager instance.
    
    Returns:
        ConfigManager instance
    """
    global _config_manager
    if _config_manager is None:
        _config_manager = ConfigManager()
    return _config_manager


def initialize_config(config_path: str) -> ConfigManager:
    """
    Initialize global configuration manager with custom path.
    
    Args:
        config_path: Path to configuration file
        
    Returns:
        ConfigManager instance
    """
    global _config_manager
    _config_manager = ConfigManager(config_path)
    return _config_manager