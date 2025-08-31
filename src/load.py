"""
Data loading module for the ETL pipeline.
Handles loading transformed data into various destinations.
"""

import pandas as pd
import numpy as np
from pathlib import Path
from typing import Dict, Any, Optional, List
from datetime import datetime
import json

from .utils.logger import ETLLogger, log_execution_time, ProgressLogger
from .utils.database import DatabaseManager, DataQualityChecker
from .utils.config import DatabaseConfig, get_config


class DataLoader:
    """Data loader class for loading data into various destinations."""
    
    def __init__(self, db_config: DatabaseConfig):
        """
        Initialize data loader.
        
        Args:
            db_config: Database configuration
        """
        self.db_config = db_config
        self.logger = ETLLogger.get_logger()
        self.db_manager = DatabaseManager(db_config)
        self.quality_checker = DataQualityChecker(self.db_manager)
        self.load_metadata = {}
    
    @log_execution_time
    def load(self, df: pd.DataFrame, table_name: str = None, 
             export_options: Dict[str, Any] = None) -> Dict[str, Any]:
        """
        Main loading method that handles multiple output formats.
        
        Args:
            df: Transformed DataFrame to load
            table_name: Database table name
            export_options: Dictionary with export options
            
        Returns:
            Dictionary with load results
        """
        if df.empty:
            raise ValueError("Cannot load empty DataFrame")
        
        # Use configured table name if not provided
        table_name = table_name or self._get_table_name()
        
        self.logger.info(f"Starting data loading process for table '{table_name}'")
        
        load_results = {
            'table_name': table_name,
            'record_count': len(df),
            'load_timestamp': datetime.now().isoformat(),
            'outputs': {}
        }
        
        try:
            # Load to database
            db_result = self._load_to_database(df, table_name)
            load_results['outputs']['database'] = db_result
            
            # Export to files if requested
            if export_options:
                file_results = self._export_to_files(df, export_options)
                load_results['outputs']['files'] = file_results
            
            # Perform post-load validation
            validation_results = self._validate_loaded_data(table_name, df)
            load_results['validation'] = validation_results
            
            # Store metadata
            self.load_metadata = load_results
            
            self.logger.info(f"Data loading completed successfully for {len(df)} records")
            return load_results
            
        except Exception as e:
            self.logger.error(f"Data loading failed: {e}")
            load_results['error'] = str(e)
            raise
    
    def _get_table_name(self) -> str:
        """Get table name from configuration."""
        if self.db_config.type == 'sqlite':
            return self.db_config.sqlite_table or 'sales_transactions'
        elif self.db_config.type == 'postgresql':
            return self.db_config.pg_table or 'sales_transactions'
        else:
            return 'sales_transactions'
    
    @log_execution_time
    def _load_to_database(self, df: pd.DataFrame, table_name: str) -> Dict[str, Any]:
        """
        Load data into database.
        
        Args:
            df: DataFrame to load
            table_name: Target table name
            
        Returns:
            Dictionary with database load results
        """
        try:
            # Check if this is an incremental load
            is_incremental = self._is_incremental_load(df, table_name)
            
            if is_incremental:
                # Handle incremental load
                return self._incremental_load(df, table_name)
            else:
                # Handle full load
                return self._full_load(df, table_name)
                
        except Exception as e:
            self.logger.error(f"Database load failed: {e}")
            raise
    
    def _is_incremental_load(self, df: pd.DataFrame, table_name: str) -> bool:
        """
        Determine if this should be an incremental load.
        
        Args:
            df: DataFrame to load
            table_name: Target table name
            
        Returns:
            True if incremental load should be performed
        """
        # Check if table exists and has data
        if not self.db_manager.table_exists(table_name):
            return False
        
        table_info = self.db_manager.get_table_info(table_name)
        existing_count = table_info.get('row_count', 0)
        
        # If existing table has data and new data is significantly smaller,
        # assume incremental load
        if existing_count > 0 and len(df) < existing_count * 0.5:
            return True
        
        return False
    
    def _full_load(self, df: pd.DataFrame, table_name: str) -> Dict[str, Any]:
        """
        Perform full data load (replace existing data).
        
        Args:
            df: DataFrame to load
            table_name: Target table name
            
        Returns:
            Dictionary with load results
        """
        start_time = datetime.now()
        
        try:
            # Create or replace table
            self.db_manager.create_table_from_dataframe(df, table_name, if_exists='replace')
            
            # Insert data
            chunk_size = get_config().get('processing.chunk_size', 10000)
            self.db_manager.insert_dataframe(df, table_name, if_exists='replace', chunk_size=chunk_size)
            
            # Verify load
            final_count = self.db_manager.execute_query(f"SELECT COUNT(*) as count FROM {table_name}")
            loaded_count = final_count.iloc[0]['count']
            
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            result = {
                'load_type': 'full',
                'records_loaded': loaded_count,
                'duration_seconds': duration,
                'success': loaded_count == len(df)
            }
            
            self.logger.info(f"Full load completed: {loaded_count} records in {duration:.2f} seconds")
            return result
            
        except Exception as e:
            self.logger.error(f"Full load failed: {e}")
            raise
    
    def _incremental_load(self, df: pd.DataFrame, table_name: str) -> Dict[str, Any]:
        """
        Perform incremental data load (append new/update existing).
        
        Args:
            df: DataFrame to load
            table_name: Target table name
            
        Returns:
            Dictionary with load results
        """
        start_time = datetime.now()
        
        try:
            # Get existing data to identify new/updated records
            existing_df = self.db_manager.execute_query(f"SELECT * FROM {table_name}")
            
            # Find key columns for matching
            key_columns = self._identify_key_columns(df)
            
            if key_columns:
                # Merge to identify new records
                merged = df.merge(
                    existing_df[key_columns], 
                    on=key_columns, 
                    how='left', 
                    indicator=True
                )
                new_records = merged[merged['_merge'] == 'left_only'].drop('_merge', axis=1)
                
                if not new_records.empty:
                    # Insert only new records
                    self.db_manager.insert_dataframe(
                        new_records, table_name, if_exists='append'
                    )
                    loaded_count = len(new_records)
                else:
                    loaded_count = 0
            else:
                # No key columns found, append all data
                self.db_manager.insert_dataframe(df, table_name, if_exists='append')
                loaded_count = len(df)
            
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            result = {
                'load_type': 'incremental',
                'records_loaded': loaded_count,
                'key_columns': key_columns,
                'duration_seconds': duration,
                'success': True
            }
            
            self.logger.info(f"Incremental load completed: {loaded_count} new records in {duration:.2f} seconds")
            return result
            
        except Exception as e:
            self.logger.error(f"Incremental load failed: {e}")
            raise
    
    def _identify_key_columns(self, df: pd.DataFrame) -> List[str]:
        """
        Identify key columns for incremental loading.
        
        Args:
            df: DataFrame to analyze
            
        Returns:
            List of key column names
        """
        potential_keys = []
        
        # Look for ID columns
        id_patterns = [
    r'.*id',
    r'^id.*',
    r'.*_id',
    r'transaction.*',
    r'.*number'
]

        for col in df.columns:
            for pattern in id_patterns:
                if re.match(pattern, col.lower()):
                    potential_keys.append(col)
                    break
        
        # Verify uniqueness
        key_columns = []
        for col in potential_keys:
            if df[col].nunique() == len(df):  # Unique values
                key_columns.append(col)
        
        return key_columns[:2]  # Use at most 2 key columns
    
    @log_execution_time
    def _export_to_files(self, df: pd.DataFrame, export_options: Dict[str, Any]) -> Dict[str, Any]:
        """
        Export DataFrame to various file formats.
        
        Args:
            df: DataFrame to export
            export_options: Export configuration
            
        Returns:
            Dictionary with export results
        """
        file_results = {}
        
        # Ensure output directory exists
        output_dir = Path("data/processed")
        output_dir.mkdir(parents=True, exist_ok=True)
        
        # Export to CSV
        if export_options.get('export_csv', False):
            csv_path = export_options.get('csv_path', 'data/processed/sales_clean.csv')
            csv_result = self._export_to_csv(df, csv_path)
            file_results['csv'] = csv_result
        
        # Export to Parquet
        if export_options.get('export_parquet', False):
            parquet_path = export_options.get('parquet_path', 'data/processed/sales_clean.parquet')
            parquet_result = self._export_to_parquet(df, parquet_path)
            file_results['parquet'] = parquet_result
        
        # Export to Excel
        if export_options.get('export_excel', False):
            excel_path = export_options.get('excel_path', 'data/processed/sales_clean.xlsx')
            excel_result = self._export_to_excel(df, excel_path)
            file_results['excel'] = excel_result
        
        # Export to JSON
        if export_options.get('export_json', False):
            json_path = export_options.get('json_path', 'data/processed/sales_clean.json')
            json_result = self._export_to_json(df, json_path)
            file_results['json'] = json_result
        
        return file_results
    
    def _export_to_csv(self, df: pd.DataFrame, file_path: str) -> Dict[str, Any]:
        """Export DataFrame to CSV file."""
        try:
            start_time = datetime.now()
            
            file_path = Path(file_path)
            file_path.parent.mkdir(parents=True, exist_ok=True)
            
            df.to_csv(file_path, index=False, encoding='utf-8')
            
            end_time = datetime.now()
            file_size_mb = file_path.stat().st_size / (1024**2)
            
            result = {
                'format': 'csv',
                'file_path': str(file_path),
                'file_size_mb': file_size_mb,
                'duration_seconds': (end_time - start_time).total_seconds(),
                'success': True
            }
            
            self.logger.info(f"CSV export completed: {file_path} ({file_size_mb:.2f} MB)")
            return result
            
        except Exception as e:
            self.logger.error(f"CSV export failed: {e}")
            return {'format': 'csv', 'success': False, 'error': str(e)}
    
    def _export_to_parquet(self, df: pd.DataFrame, file_path: str) -> Dict[str, Any]:
        """Export DataFrame to Parquet file."""
        try:
            start_time = datetime.now()
            
            file_path = Path(file_path)
            file_path.parent.mkdir(parents=True, exist_ok=True)
            
            df.to_parquet(file_path, index=False, compression='snappy')
            
            end_time = datetime.now()
            file_size_mb = file_path.stat().st_size / (1024**2)
            
            result = {
                'format': 'parquet',
                'file_path': str(file_path),
                'file_size_mb': file_size_mb,
                'duration_seconds': (end_time - start_time).total_seconds(),
                'success': True
            }
            
            self.logger.info(f"Parquet export completed: {file_path} ({file_size_mb:.2f} MB)")
            return result
            
        except Exception as e:
            self.logger.error(f"Parquet export failed: {e}")
            return {'format': 'parquet', 'success': False, 'error': str(e)}
    
    def _export_to_excel(self, df: pd.DataFrame, file_path: str) -> Dict[str, Any]:
        """Export DataFrame to Excel file."""
        try:
            start_time = datetime.now()
            
            file_path = Path(file_path)
            file_path.parent.mkdir(parents=True, exist_ok=True)
            
            with pd.ExcelWriter(file_path, engine='openpyxl') as writer:
                df.to_excel(writer, sheet_name='Data', index=False)
                
                # Add a summary sheet
                summary_df = pd.DataFrame({
                    'Metric': ['Total Records', 'Columns', 'Export Date'],
                    'Value': [len(df), len(df.columns), datetime.now().strftime('%Y-%m-%d %H:%M:%S')]
                })
                summary_df.to_excel(writer, sheet_name='Summary', index=False)
            
            end_time = datetime.now()
            file_size_mb = file_path.stat().st_size / (1024**2)
            
            result = {
                'format': 'excel',
                'file_path': str(file_path),
                'file_size_mb': file_size_mb,
                'duration_seconds': (end_time - start_time).total_seconds(),
                'success': True
            }
            
            self.logger.info(f"Excel export completed: {file_path} ({file_size_mb:.2f} MB)")
            return result
            
        except Exception as e:
            self.logger.error(f"Excel export failed: {e}")
            return {'format': 'excel', 'success': False, 'error': str(e)}
    
    def _export_to_json(self, df: pd.DataFrame, file_path: str) -> Dict[str, Any]:
        """Export DataFrame to JSON file."""
        try:
            start_time = datetime.now()
            
            file_path = Path(file_path)
            file_path.parent.mkdir(parents=True, exist_ok=True)
            
            # Convert DataFrame to JSON with proper date handling
            df_copy = df.copy()
            
            # Convert datetime columns to strings
            for col in df_copy.select_dtypes(include=['datetime64']).columns:
                df_copy[col] = df_copy[col].dt.strftime('%Y-%m-%d %H:%M:%S')
            
            # Export to JSON
            json_data = {
                'metadata': {
                    'export_date': datetime.now().isoformat(),
                    'record_count': len(df_copy),
                    'columns': list(df_copy.columns)
                },
                'data': df_copy.to_dict(orient='records')
            }
            
            with open(file_path, 'w', encoding='utf-8') as f:
                json.dump(json_data, f, indent=2, ensure_ascii=False)
            
            end_time = datetime.now()
            file_size_mb = file_path.stat().st_size / (1024**2)
            
            result = {
                'format': 'json',
                'file_path': str(file_path),
                'file_size_mb': file_size_mb,
                'duration_seconds': (end_time - start_time).total_seconds(),
                'success': True
            }
            
            self.logger.info(f"JSON export completed: {file_path} ({file_size_mb:.2f} MB)")
            return result
            
        except Exception as e:
            self.logger.error(f"JSON export failed: {e}")
            return {'format': 'json', 'success': False, 'error': str(e)}
    
    @log_execution_time
    def _validate_loaded_data(self, table_name: str, original_df: pd.DataFrame) -> Dict[str, Any]:
        """
        Validate that data was loaded correctly.
        
        Args:
            table_name: Name of the loaded table
            original_df: Original DataFrame for comparison
            
        Returns:
            Dictionary with validation results
        """
        try:
            # Perform comprehensive data quality check
            quality_results = self.quality_checker.check_data_integrity(
                table_name, 
                expected_columns=list(original_df.columns)
            )
            
            # Additional load-specific validations
            loaded_df = self.db_manager.execute_query(f"SELECT * FROM {table_name} LIMIT 1000")
            
            validation_results = {
                'data_quality': quality_results,
                'record_count_match': quality_results['row_count'] >= len(original_df),
                'column_count_match': len(quality_results['columns']) == len(original_df.columns),
                'sample_data_match': self._compare_sample_data(original_df.head(), loaded_df.head()),
                'validation_timestamp': datetime.now().isoformat()
            }
            
            # Overall validation status
            validation_results['overall_success'] = (
                quality_results['passed'] and
                validation_results['record_count_match'] and
                validation_results['column_count_match']
            )
            
            if validation_results['overall_success']:
                self.logger.info("Data validation passed successfully")
            else:
                self.logger.warning("Data validation found issues")
            
            return validation_results
            
        except Exception as e:
            self.logger.error(f"Data validation failed: {e}")
            return {
                'overall_success': False,
                'error': str(e),
                'validation_timestamp': datetime.now().isoformat()
            }
    
    def _compare_sample_data(self, original_sample: pd.DataFrame, 
                           loaded_sample: pd.DataFrame) -> Dict[str, Any]:
        """
        Compare sample data between original and loaded DataFrames.
        
        Args:
            original_sample: Sample from original DataFrame
            loaded_sample: Sample from loaded DataFrame
            
        Returns:
            Dictionary with comparison results
        """
        try:
            if original_sample.empty or loaded_sample.empty:
                return {'match': False, 'reason': 'One or both samples are empty'}
            
            # Compare shapes
            if original_sample.shape != loaded_sample.shape:
                return {
                    'match': False, 
                    'reason': f'Shape mismatch: {original_sample.shape} vs {loaded_sample.shape}'
                }
            
            # Compare column names (order-independent)
            original_cols = set(original_sample.columns)
            loaded_cols = set(loaded_sample.columns)
            
            if original_cols != loaded_cols:
                missing_cols = original_cols - loaded_cols
                extra_cols = loaded_cols - original_cols
                return {
                    'match': False,
                    'reason': f'Column mismatch - Missing: {missing_cols}, Extra: {extra_cols}'
                }
            
            return {'match': True, 'reason': 'Sample data matches successfully'}
            
        except Exception as e:
            return {'match': False, 'reason': f'Comparison failed: {str(e)}'}
    
    def create_data_lineage_report(self) -> Dict[str, Any]:
        """
        Create a data lineage report for the loaded data.
        
        Returns:
            Dictionary with lineage information
        """
        return {
            'pipeline_id': f"etl_pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            'load_metadata': self.load_metadata,
            'database_config': {
                'type': self.db_config.type,
                'table_name': self._get_table_name()
            },
            'data_flow': [
                {'step': 'extract', 'description': 'Data extracted from source file'},
                {'step': 'transform', 'description': 'Data cleaned and transformed'},
                {'step': 'load', 'description': 'Data loaded into target destinations'}
            ],
            'created_at': datetime.now().isoformat()
        }
    
    def cleanup_old_data(self, table_name: str, retention_days: int = 90) -> Dict[str, Any]:
        """
        Clean up old data based on retention policy.
        
        Args:
            table_name: Name of the table to clean
            retention_days: Number of days to retain data
            
        Returns:
            Dictionary with cleanup results
        """
        try:
            # Find date columns
            table_info = self.db_manager.get_table_info(table_name)
            date_columns = [
                col['name'] for col in table_info['columns'] 
                if 'date' in col['type'].lower() or 'timestamp' in col['type'].lower()
            ]
            
            if not date_columns:
                return {'cleaned_records': 0, 'message': 'No date columns found for cleanup'}
            
            # Use the first date column for cleanup
            date_col = date_columns[0]
            cutoff_date = datetime.now() - timedelta(days=retention_days)
            
            # Count records to be deleted
            count_query = f"""
            SELECT COUNT(*) as count 
            FROM {table_name} 
            WHERE {date_col} < '{cutoff_date.strftime('%Y-%m-%d')}'
            """
            count_result = self.db_manager.execute_query(count_query)
            records_to_delete = count_result.iloc[0]['count']
            
            if records_to_delete > 0:
                # Delete old records
                delete_query = f"""
                DELETE FROM {table_name} 
                WHERE {date_col} < '{cutoff_date.strftime('%Y-%m-%d')}'
                """
                
                with self.db_manager.engine.connect() as conn:
                    conn.execute(delete_query)
                    conn.commit()
                
                self.logger.info(f"Cleaned up {records_to_delete} old records from {table_name}")
            
            return {
                'cleaned_records': records_to_delete,
                'cutoff_date': cutoff_date.isoformat(),
                'retention_days': retention_days
            }
            
        except Exception as e:
            self.logger.error(f"Data cleanup failed: {e}")
            return {'cleaned_records': 0, 'error': str(e)}
    
    def get_load_statistics(self, table_name: str = None) -> Dict[str, Any]:
        """
        Get comprehensive statistics about loaded data.
        
        Args:
            table_name: Table name (uses configured table if None)
            
        Returns:
            Dictionary with load statistics
        """
        table_name = table_name or self._get_table_name()
        
        try:
            # Basic table statistics
            table_info = self.db_manager.get_table_info(table_name)
            
            if not table_info:
                return {'error': f'Table {table_name} not found'}
            
            # Get sample data for analysis
            sample_query = f"SELECT * FROM {table_name} LIMIT 10000"
            sample_df = self.db_manager.execute_query(sample_query)
            
            statistics = {
                'table_info': table_info,
                'load_metadata': self.load_metadata,
                'data_profile': {
                    'numeric_summary': {},
                    'categorical_summary': {},
                    'temporal_summary': {}
                }
            }
            
            if not sample_df.empty:
                # Numeric columns statistics
                numeric_cols = sample_df.select_dtypes(include=[np.number]).columns
                for col in numeric_cols:
                    statistics['data_profile']['numeric_summary'][col] = {
                        'count': sample_df[col].count(),
                        'mean': sample_df[col].mean(),
                        'std': sample_df[col].std(),
                        'min': sample_df[col].min(),
                        'max': sample_df[col].max(),
                        'median': sample_df[col].median()
                    }
                
                # Categorical columns statistics
                categorical_cols = sample_df.select_dtypes(include=['object', 'category']).columns
                for col in categorical_cols:
                    value_counts = sample_df[col].value_counts().head(5)
                    statistics['data_profile']['categorical_summary'][col] = {
                        'unique_count': sample_df[col].nunique(),
                        'top_values': value_counts.to_dict(),
                        'null_count': sample_df[col].isnull().sum()
                    }
                
                # Temporal columns statistics
                datetime_cols = sample_df.select_dtypes(include=['datetime64']).columns
                for col in datetime_cols:
                    statistics['data_profile']['temporal_summary'][col] = {
                        'min_date': sample_df[col].min(),
                        'max_date': sample_df[col].max(),
                        'date_range_days': (sample_df[col].max() - sample_df[col].min()).days
                    }
            
            return statistics
            
        except Exception as e:
            self.logger.error(f"Failed to get load statistics: {e}")
            return {'error': str(e)}
    
    def close(self) -> None:
        """Close database connections and cleanup resources."""
        try:
            if self.db_manager:
                self.db_manager.close()
            self.logger.info("Data loader resources cleaned up")
        except Exception as e:
            self.logger.error(f"Error closing data loader: {e}")
    
    def __enter__(self):
        """Context manager entry."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()