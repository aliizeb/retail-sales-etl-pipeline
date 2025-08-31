"""
Database utilities for the ETL pipeline.
"""

import sqlite3
import pandas as pd
from pathlib import Path
from typing import Optional, Dict, Any, List
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.exc import SQLAlchemyError
import psycopg2
from psycopg2.extras import execute_values

from .config import DatabaseConfig
from .logger import ETLLogger, log_execution_time


class DatabaseManager:
    """Database manager for ETL operations."""
    
    def __init__(self, config: DatabaseConfig):
        """
        Initialize database manager.
        
        Args:
            config: Database configuration
        """
        self.config = config
        self.logger = ETLLogger.get_logger()
        self.engine = self._create_engine()
    
    def _create_engine(self):
        """
        Create SQLAlchemy engine based on configuration.
        
        Returns:
            SQLAlchemy engine
        """
        if self.config.type == 'sqlite':
            # Ensure directory exists
            db_path = Path(self.config.sqlite_path)
            db_path.parent.mkdir(parents=True, exist_ok=True)
            
            connection_string = f"sqlite:///{self.config.sqlite_path}"
            self.logger.info(f"Creating SQLite connection: {self.config.sqlite_path}")
            
        elif self.config.type == 'postgresql':
            connection_string = (
                f"postgresql://{self.config.pg_username}:{self.config.pg_password}@"
                f"{self.config.pg_host}:{self.config.pg_port}/{self.config.pg_database}"
            )
            self.logger.info(f"Creating PostgreSQL connection: {self.config.pg_host}:{self.config.pg_port}")
            
        else:
            raise ValueError(f"Unsupported database type: {self.config.type}")
        
        try:
            engine = create_engine(
                connection_string,
                echo=False,  # Set to True for SQL debugging
                future=True
            )
            
            # Test connection
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            
            return engine
            
        except SQLAlchemyError as e:
            self.logger.error(f"Failed to create database engine: {e}")
            raise
    
    @log_execution_time
    def test_connection(self) -> bool:
        """
        Test database connection.
        
        Returns:
            True if connection successful
        """
        try:
            with self.engine.connect() as conn:
                result = conn.execute(text("SELECT 1")).fetchone()
                self.logger.info("Database connection successful")
                return True
        except Exception as e:
            self.logger.error(f"Database connection failed: {e}")
            return False
    
    @log_execution_time
    def create_table_from_dataframe(self, df: pd.DataFrame, table_name: str, 
                                  if_exists: str = 'replace') -> None:
        """
        Create table from DataFrame structure.
        
        Args:
            df: Pandas DataFrame
            table_name: Name of the table to create
            if_exists: What to do if table exists ('fail', 'replace', 'append')
        """
        try:
            self.logger.info(f"Creating table '{table_name}' with {len(df.columns)} columns")
            
            # Use pandas to_sql for automatic table creation
            df.head(0).to_sql(  # Only use structure, no data
                name=table_name,
                con=self.engine,
                if_exists=if_exists,
                index=False,
                method=None
            )
            
            self.logger.info(f"Table '{table_name}' created successfully")
            
        except Exception as e:
            self.logger.error(f"Failed to create table '{table_name}': {e}")
            raise
    
    @log_execution_time
    def insert_dataframe(self, df: pd.DataFrame, table_name: str, 
                        if_exists: str = 'append', chunk_size: int = 10000) -> None:
        """
        Insert DataFrame into database table.
        
        Args:
            df: Pandas DataFrame to insert
            table_name: Target table name
            if_exists: What to do if table exists ('fail', 'replace', 'append')
            chunk_size: Number of rows to insert per batch
        """
        try:
            self.logger.info(f"Inserting {len(df)} rows into '{table_name}'")
            
            # Insert data in chunks for better performance
            for i in range(0, len(df), chunk_size):
                chunk = df.iloc[i:i + chunk_size]
                chunk.to_sql(
                    name=table_name,
                    con=self.engine,
                    if_exists=if_exists if i == 0 else 'append',
                    index=False,
                    method=self._get_insert_method()
                )
                
                progress = min((i + chunk_size) / len(df) * 100, 100)
                self.logger.info(f"Insert progress: {progress:.1f}%")
            
            self.logger.info(f"Successfully inserted {len(df)} rows into '{table_name}'")
            
        except Exception as e:
            self.logger.error(f"Failed to insert data into '{table_name}': {e}")
            raise
    
    def _get_insert_method(self):
        """Get optimal insert method based on database type."""
        if self.config.type == 'postgresql':
            return self._postgresql_insert_method
        return None  # Use default pandas method for SQLite
    
    def _postgresql_insert_method(self, pd_table, conn, keys, data_iter):
        """
        Custom PostgreSQL insert method using execute_values for better performance.
        
        Args:
            pd_table: Pandas table metadata
            conn: Database connection
            keys: Column names
            data_iter: Data iterator
        """
        data = [list(row) for row in data_iter]
        
        cols = ','.join(['"{}"'.format(k) for k in keys])
        table_name = pd_table.name
        
        sql = f'INSERT INTO {table_name} ({cols}) VALUES %s'
        
        with conn.connection.cursor() as cursor:
            execute_values(cursor, sql, data)
    
    @log_execution_time
    def execute_query(self, query: str) -> pd.DataFrame:
        """
        Execute SQL query and return results as DataFrame.
        
        Args:
            query: SQL query string
            
        Returns:
            Query results as DataFrame
        """
        try:
            self.logger.info(f"Executing query: {query[:100]}...")
            
            with self.engine.connect() as conn:
                result = pd.read_sql(query, conn)
            
            self.logger.info(f"Query returned {len(result)} rows")
            return result
            
        except Exception as e:
            self.logger.error(f"Query execution failed: {e}")
            raise
    
    def table_exists(self, table_name: str) -> bool:
        """
        Check if table exists in database.
        
        Args:
            table_name: Name of the table to check
            
        Returns:
            True if table exists
        """
        try:
            inspector = inspect(self.engine)
            return table_name in inspector.get_table_names()
        except Exception as e:
            self.logger.error(f"Error checking table existence: {e}")
            return False
    
    def get_table_info(self, table_name: str) -> Dict[str, Any]:
        """
        Get information about a table.
        
        Args:
            table_name: Name of the table
            
        Returns:
            Dictionary with table information
        """
        if not self.table_exists(table_name):
            return {}
        
        try:
            inspector = inspect(self.engine)
            columns = inspector.get_columns(table_name)
            
            # Get row count
            with self.engine.connect() as conn:
                count_result = conn.execute(
                    text(f"SELECT COUNT(*) FROM {table_name}")
                ).fetchone()
                row_count = count_result[0] if count_result else 0
            
            return {
                'table_name': table_name,
                'columns': [
                    {
                        'name': col['name'],
                        'type': str(col['type']),
                        'nullable': col['nullable']
                    }
                    for col in columns
                ],
                'row_count': row_count
            }
            
        except Exception as e:
            self.logger.error(f"Error getting table info: {e}")
            return {}
    
    @log_execution_time
    def truncate_table(self, table_name: str) -> None:
        """
        Truncate (empty) a table.
        
        Args:
            table_name: Name of the table to truncate
        """
        try:
            with self.engine.connect() as conn:
                if self.config.type == 'sqlite':
                    conn.execute(text(f"DELETE FROM {table_name}"))
                else:
                    conn.execute(text(f"TRUNCATE TABLE {table_name}"))
                conn.commit()
            
            self.logger.info(f"Table '{table_name}' truncated successfully")
            
        except Exception as e:
            self.logger.error(f"Failed to truncate table '{table_name}': {e}")
            raise
    
    @log_execution_time
    def drop_table(self, table_name: str) -> None:
        """
        Drop a table.
        
        Args:
            table_name: Name of the table to drop
        """
        try:
            with self.engine.connect() as conn:
                conn.execute(text(f"DROP TABLE IF EXISTS {table_name}"))
                conn.commit()
            
            self.logger.info(f"Table '{table_name}' dropped successfully")
            
        except Exception as e:
            self.logger.error(f"Failed to drop table '{table_name}': {e}")
            raise
    
    def get_table_schema_sql(self, table_name: str) -> str:
        """
        Generate CREATE TABLE SQL statement for existing table.
        
        Args:
            table_name: Name of the table
            
        Returns:
            CREATE TABLE SQL statement
        """
        if not self.table_exists(table_name):
            return ""
        
        try:
            inspector = inspect(self.engine)
            columns = inspector.get_columns(table_name)
            
            column_definitions = []
            for col in columns:
                col_def = f'"{col["name"]}" {col["type"]}'
                if not col["nullable"]:
                    col_def += " NOT NULL"
                column_definitions.append(col_def)
            
            sql = f"CREATE TABLE {table_name} (\n"
            sql += ",\n".join(f"    {col_def}" for col_def in column_definitions)
            sql += "\n);"
            
            return sql
            
        except Exception as e:
            self.logger.error(f"Error generating schema SQL: {e}")
            return ""
    
    def backup_table(self, table_name: str, backup_path: str) -> None:
        """
        Backup table to CSV file.
        
        Args:
            table_name: Name of the table to backup
            backup_path: Path to save backup file
        """
        try:
            df = self.execute_query(f"SELECT * FROM {table_name}")
            
            backup_file = Path(backup_path)
            backup_file.parent.mkdir(parents=True, exist_ok=True)
            
            df.to_csv(backup_file, index=False)
            
            self.logger.info(f"Table '{table_name}' backed up to {backup_path}")
            
        except Exception as e:
            self.logger.error(f"Failed to backup table '{table_name}': {e}")
            raise
    
    def close(self) -> None:
        """Close database connection."""
        try:
            if self.engine:
                self.engine.dispose()
                self.logger.info("Database connection closed")
        except Exception as e:
            self.logger.error(f"Error closing database connection: {e}")
    
    def __enter__(self):
        """Context manager entry."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()


class DataQualityChecker:
    """Data quality checker for database operations."""
    
    def __init__(self, db_manager: DatabaseManager):
        """
        Initialize data quality checker.
        
        Args:
            db_manager: Database manager instance
        """
        self.db_manager = db_manager
        self.logger = ETLLogger.get_logger()
    
    def check_data_integrity(self, table_name: str, 
                           expected_columns: List[str] = None) -> Dict[str, Any]:
        """
        Perform comprehensive data integrity checks.
        
        Args:
            table_name: Name of the table to check
            expected_columns: List of expected column names
            
        Returns:
            Dictionary with check results
        """
        results = {
            'table_name': table_name,
            'checks': {},
            'passed': True,
            'issues': []
        }
        
        try:
            # Basic table info
            table_info = self.db_manager.get_table_info(table_name)
            if not table_info:
                results['passed'] = False
                results['issues'].append("Table does not exist")
                return results
            
            results['row_count'] = table_info['row_count']
            results['columns'] = [col['name'] for col in table_info['columns']]
            
            # Check expected columns
            if expected_columns:
                missing_cols = set(expected_columns) - set(results['columns'])
                if missing_cols:
                    results['passed'] = False
                    results['issues'].append(f"Missing columns: {missing_cols}")
                results['checks']['expected_columns'] = len(missing_cols) == 0
            
            # Check for empty table
            if table_info['row_count'] == 0:
                results['passed'] = False
                results['issues'].append("Table is empty")
            results['checks']['non_empty'] = table_info['row_count'] > 0
            
            # Check for null values in key columns
            null_checks = self._check_null_values(table_name, results['columns'])
            results['checks']['null_values'] = null_checks
            
            # Check for duplicates
            duplicate_count = self._check_duplicates(table_name)
            results['checks']['duplicates'] = {
                'count': duplicate_count,
                'percentage': (duplicate_count / table_info['row_count'] * 100) 
                             if table_info['row_count'] > 0 else 0
            }
            
            self.logger.info(f"Data integrity check completed for '{table_name}'")
            
        except Exception as e:
            self.logger.error(f"Data integrity check failed: {e}")
            results['passed'] = False
            results['issues'].append(f"Check failed: {str(e)}")
        
        return results
    
    def _check_null_values(self, table_name: str, columns: List[str]) -> Dict[str, Any]:
        """Check for null values in table columns."""
        null_info = {}
        
        try:
            for col in columns:
                query = f"""
                SELECT 
                    COUNT(*) as total_rows,
                    COUNT("{col}") as non_null_rows,
                    COUNT(*) - COUNT("{col}") as null_rows
                FROM {table_name}
                """
                
                result = self.db_manager.execute_query(query)
                if not result.empty:
                    row = result.iloc[0]
                    null_count = row['null_rows']
                    total_count = row['total_rows']
                    
                    null_info[col] = {
                        'null_count': null_count,
                        'null_percentage': (null_count / total_count * 100) if total_count > 0 else 0
                    }
        
        except Exception as e:
            self.logger.error(f"Null value check failed: {e}")
        
        return null_info
    
    def _check_duplicates(self, table_name: str) -> int:
        """Check for duplicate rows in table."""
        try:
            # Get table info to construct duplicate check
            table_info = self.db_manager.get_table_info(table_name)
            columns = [col['name'] for col in table_info['columns']]
            
            # Create column list for GROUP BY
            col_list = ', '.join([f'"{col}"' for col in columns])
            
            query = f"""
            SELECT COUNT(*) as duplicate_count
            FROM (
                SELECT {col_list}, COUNT(*) as cnt
                FROM {table_name}
                GROUP BY {col_list}
                HAVING COUNT(*) > 1
            ) duplicates
            """
            
            result = self.db_manager.execute_query(query)
            return result.iloc[0]['duplicate_count'] if not result.empty else 0
            
        except Exception as e:
            self.logger.error(f"Duplicate check failed: {e}")
            return 0