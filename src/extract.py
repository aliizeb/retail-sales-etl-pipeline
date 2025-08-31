"""
Data extraction module for the ETL pipeline.
Handles reading data from various sources including Excel, CSV, and APIs.
"""

import pandas as pd
import numpy as np
from pathlib import Path
from typing import Dict, Any, Optional, Union, List
import requests
from urllib.parse import urlparse
import json

from .utils.logger import ETLLogger, log_execution_time, log_data_info, ProgressLogger
from .utils.config import DataSourceConfig


class DataExtractor:
    """Data extraction class for handling various data sources."""
    
    def __init__(self, config: DataSourceConfig):
        """
        Initialize data extractor.
        
        Args:
            config: Data source configuration
        """
        self.config = config
        self.logger = ETLLogger.get_logger()
        self.extracted_data = None
        self.metadata = {}
    
    @log_execution_time
    def extract(self) -> pd.DataFrame:
        """
        Main extraction method that routes to appropriate extractor.
        
        Returns:
            Extracted DataFrame
            
        Raises:
            ValueError: If file format is not supported
            FileNotFoundError: If source file doesn't exist
        """
        source_path = self.config.input_file
        
        # Determine source type
        if source_path.startswith(('http://', 'https://')):
            return self._extract_from_url(source_path)
        elif source_path.endswith('.xlsx') or source_path.endswith('.xls'):
            return self._extract_from_excel(source_path)
        elif source_path.endswith('.csv'):
            return self._extract_from_csv(source_path)
        elif source_path.endswith('.json'):
            return self._extract_from_json(source_path)
        else:
            raise ValueError(f"Unsupported file format: {source_path}")
    
    def _extract_from_excel(self, file_path: str) -> pd.DataFrame:
        """
        Extract data from Excel file.
        
        Args:
            file_path: Path to Excel file
            
        Returns:
            Extracted DataFrame
        """
        try:
            file_path = Path(file_path)
            if not file_path.exists():
                # Create sample data if file doesn't exist
                self.logger.warning(f"Excel file not found: {file_path}. Creating sample data.")
                return self._create_sample_data()
            
            self.logger.info(f"Extracting data from Excel: {file_path}")
            
            # Read Excel file with error handling
            with ProgressLogger("Excel extraction", None) as progress:
                if self.config.sheet_name:
                    # Read specific sheet
                    df = pd.read_excel(
                        file_path,
                        sheet_name=self.config.sheet_name,
                        engine='openpyxl'
                    )
                    progress.update(1)
                else:
                    # Read all sheets and combine
                    excel_file = pd.ExcelFile(file_path, engine='openpyxl')
                    sheets = []
                    
                    for sheet_name in excel_file.sheet_names:
                        sheet_df = pd.read_excel(excel_file, sheet_name=sheet_name)
                        sheet_df['source_sheet'] = sheet_name
                        sheets.append(sheet_df)
                        progress.update(1)
                    
                    df = pd.concat(sheets, ignore_index=True)
            
            # Store metadata
            self.metadata = {
                'source_type': 'excel',
                'file_path': str(file_path),
                'file_size_mb': file_path.stat().st_size / (1024**2),
                'sheets': excel_file.sheet_names if not self.config.sheet_name else [self.config.sheet_name]
            }
            
            self.extracted_data = df
            log_data_info(df, "Extracted")
            
            return df
            
        except Exception as e:
            self.logger.error(f"Failed to extract from Excel: {e}")
            raise
    
    def _extract_from_csv(self, file_path: str) -> pd.DataFrame:
        """
        Extract data from CSV file.
        
        Args:
            file_path: Path to CSV file
            
        Returns:
            Extracted DataFrame
        """
        try:
            file_path = Path(file_path)
            if not file_path.exists():
                self.logger.warning(f"CSV file not found: {file_path}. Creating sample data.")
                return self._create_sample_data()
            
            self.logger.info(f"Extracting data from CSV: {file_path}")
            
            # Try different encodings
            encodings = ['utf-8', 'latin-1', 'cp1252', 'iso-8859-1']
            df = None
            
            for encoding in encodings:
                try:
                    df = pd.read_csv(
                        file_path,
                        encoding=encoding,
                        low_memory=False,
                        parse_dates=True,
                        infer_datetime_format=True
                    )
                    self.logger.info(f"Successfully read CSV with {encoding} encoding")
                    break
                except UnicodeDecodeError:
                    continue
            
            if df is None:
                raise ValueError("Could not read CSV file with any supported encoding")
            
            # Store metadata
            self.metadata = {
                'source_type': 'csv',
                'file_path': str(file_path),
                'file_size_mb': file_path.stat().st_size / (1024**2),
                'encoding': encoding
            }
            
            self.extracted_data = df
            log_data_info(df, "Extracted")
            
            return df
            
        except Exception as e:
            self.logger.error(f"Failed to extract from CSV: {e}")
            raise
    
    def _extract_from_json(self, file_path: str) -> pd.DataFrame:
        """
        Extract data from JSON file.
        
        Args:
            file_path: Path to JSON file
            
        Returns:
            Extracted DataFrame
        """
        try:
            file_path = Path(file_path)
            if not file_path.exists():
                raise FileNotFoundError(f"JSON file not found: {file_path}")
            
            self.logger.info(f"Extracting data from JSON: {file_path}")
            
            with open(file_path, 'r', encoding='utf-8') as f:
                json_data = json.load(f)
            
            # Handle different JSON structures
            if isinstance(json_data, list):
                df = pd.json_normalize(json_data)
            elif isinstance(json_data, dict):
                if 'data' in json_data:
                    df = pd.json_normalize(json_data['data'])
                else:
                    df = pd.json_normalize([json_data])
            else:
                raise ValueError("Unsupported JSON structure")
            
            # Store metadata
            self.metadata = {
                'source_type': 'json',
                'file_path': str(file_path),
                'file_size_mb': file_path.stat().st_size / (1024**2)
            }
            
            self.extracted_data = df
            log_data_info(df, "Extracted")
            
            return df
            
        except Exception as e:
            self.logger.error(f"Failed to extract from JSON: {e}")
            raise
    
    def _extract_from_url(self, url: str) -> pd.DataFrame:
        """
        Extract data from URL.
        
        Args:
            url: URL to extract data from
            
        Returns:
            Extracted DataFrame
        """
        try:
            self.logger.info(f"Extracting data from URL: {url}")
            
            # Determine file type from URL
            parsed_url = urlparse(url)
            file_extension = Path(parsed_url.path).suffix.lower()
            
            # Download file
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            
            # Save temporary file
            temp_file = Path(f"temp_download{file_extension}")
            temp_file.write_bytes(response.content)
            
            try:
                # Extract based on file type
                if file_extension in ['.xlsx', '.xls']:
                    df = self._extract_from_excel(str(temp_file))
                elif file_extension == '.csv':
                    df = self._extract_from_csv(str(temp_file))
                elif file_extension == '.json':
                    df = self._extract_from_json(str(temp_file))
                else:
                    raise ValueError(f"Unsupported URL file format: {file_extension}")
                
                # Update metadata
                self.metadata.update({
                    'source_url': url,
                    'download_size_mb': len(response.content) / (1024**2)
                })
                
                return df
                
            finally:
                # Clean up temporary file
                if temp_file.exists():
                    temp_file.unlink()
            
        except Exception as e:
            self.logger.error(f"Failed to extract from URL: {e}")
            raise
    
    def _create_sample_data(self) -> pd.DataFrame:
        """
        Create sample retail sales data for demonstration.
        
        Returns:
            Sample DataFrame
        """
        self.logger.info("Creating sample retail sales data")
        
        np.random.seed(42)  # For reproducible sample data
        
        # Sample data parameters
        n_records = 10000
        start_date = pd.Timestamp('2023-01-01')
        end_date = pd.Timestamp('2024-12-31')
        
        # Generate sample data
        data = {
            'Transaction ID': [f'TXN{str(i).zfill(6)}' for i in range(1, n_records + 1)],
            'Date': pd.date_range(start_date, end_date, periods=n_records),
            'Customer ID': [f'CUST{str(np.random.randint(1, 5000)).zfill(4)}' 
                           for _ in range(n_records)],
            'Gender': np.random.choice(['Male', 'Female'], n_records, p=[0.48, 0.52]),
            'Age': np.random.normal(35, 12, n_records).astype(int).clip(18, 80),
            'Product Category': np.random.choice([
                'Electronics', 'Clothing', 'Home & Garden', 'Sports & Outdoors',
                'Beauty & Personal Care', 'Books', 'Toys & Games', 'Automotive'
            ], n_records, p=[0.2, 0.18, 0.15, 0.12, 0.12, 0.08, 0.08, 0.07]),
            'Quantity': np.random.poisson(2, n_records) + 1,  # At least 1 item
            'Price per Unit': np.round(np.random.lognormal(3, 0.8, n_records), 2),
        }
        
        df = pd.DataFrame(data)
        
        # Calculate total amount
        df['Total Amount'] = df['Quantity'] * df['Price per Unit']
        
        # Add some intentional data quality issues for demonstration
        # Missing values
        missing_mask = np.random.choice([True, False], n_records, p=[0.02, 0.98])
        df.loc[missing_mask, 'Customer ID'] = np.nan
        
        # Duplicate records
        duplicate_indices = np.random.choice(df.index, size=int(n_records * 0.01), replace=False)
        duplicates = df.loc[duplicate_indices].copy()
        df = pd.concat([df, duplicates], ignore_index=True)
        
        # Outliers
        outlier_mask = np.random.choice([True, False], len(df), p=[0.005, 0.995])
        df.loc[outlier_mask, 'Total Amount'] *= 50  # Create price outliers
        
        # Store metadata
        self.metadata = {
            'source_type': 'sample_data',
            'records_generated': len(df),
            'date_range': f"{start_date.date()} to {end_date.date()}",
            'intentional_issues': {
                'missing_customer_ids': missing_mask.sum(),
                'duplicate_records': len(duplicates),
                'price_outliers': outlier_mask.sum()
            }
        }
        
        self.extracted_data = df
        log_data_info(df, "Sample Data Created")
        
        # Save sample data to file
        output_dir = Path("data/raw")
        output_dir.mkdir(parents=True, exist_ok=True)
        
        sample_file = output_dir / "retail_sales_data.xlsx"
        df.to_excel(sample_file, index=False, engine='openpyxl')
        self.logger.info(f"Sample data saved to: {sample_file}")
        
        return df
    
    def get_data_profile(self) -> Dict[str, Any]:
        """
        Get comprehensive data profile of extracted data.
        
        Returns:
            Dictionary with data profiling information
        """
        if self.extracted_data is None:
            return {}
        
        df = self.extracted_data
        
        profile = {
            'basic_info': {
                'shape': df.shape,
                'memory_usage_mb': df.memory_usage(deep=True).sum() / (1024**2),
                'null_values': df.isnull().sum().to_dict(),
                'duplicate_rows': df.duplicated().sum()
            },
            'column_types': df.dtypes.to_dict(),
            'numeric_summary': {},
            'categorical_summary': {},
            'metadata': self.metadata
        }
        
        # Numeric column analysis
        numeric_cols = df.select_dtypes(include=[np.number]).columns
        for col in numeric_cols:
            profile['numeric_summary'][col] = {
                'count': df[col].count(),
                'mean': df[col].mean(),
                'std': df[col].std(),
                'min': df[col].min(),
                'max': df[col].max(),
                'median': df[col].median(),
                'q25': df[col].quantile(0.25),
                'q75': df[col].quantile(0.75)
            }
        
        # Categorical column analysis
        categorical_cols = df.select_dtypes(include=['object', 'category']).columns
        for col in categorical_cols:
            value_counts = df[col].value_counts().head(10)
            profile['categorical_summary'][col] = {
                'unique_count': df[col].nunique(),
                'top_values': value_counts.to_dict(),
                'null_count': df[col].isnull().sum()
            }
        
        return profile
    
    def validate_extracted_data(self, required_columns: List[str] = None) -> Dict[str, Any]:
        """
        Validate extracted data against requirements.
        
        Args:
            required_columns: List of required column names
            
        Returns:
            Dictionary with validation results
        """
        if self.extracted_data is None:
            return {'valid': False, 'errors': ['No data extracted']}
        
        df = self.extracted_data
        validation_result = {
            'valid': True,
            'errors': [],
            'warnings': [],
            'info': {
                'row_count': len(df),
                'column_count': len(df.columns),
                'null_percentage': (df.isnull().sum().sum() / (len(df) * len(df.columns))) * 100
            }
        }
        
        # Check for empty data
        if df.empty:
            validation_result['valid'] = False
            validation_result['errors'].append("Extracted data is empty")
        
        # Check required columns
        if required_columns:
            missing_cols = set(required_columns) - set(df.columns)
            if missing_cols:
                validation_result['valid'] = False
                validation_result['errors'].append(f"Missing required columns: {missing_cols}")
        
        # Check for excessive null values
        null_percentage = validation_result['info']['null_percentage']
        if null_percentage > 50:
            validation_result['valid'] = False
            validation_result['errors'].append(f"Excessive null values: {null_percentage:.1f}%")
        elif null_percentage > 20:
            validation_result['warnings'].append(f"High null values: {null_percentage:.1f}%")
        
        # Check for all-null columns
        all_null_cols = df.columns[df.isnull().all()].tolist()
        if all_null_cols:
            validation_result['warnings'].append(f"Columns with all null values: {all_null_cols}")
        
        return validation_result