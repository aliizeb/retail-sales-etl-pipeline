"""
Data transformation module for the ETL pipeline.
Handles data cleaning, preprocessing, and feature engineering.
"""

import pandas as pd
import numpy as np
from typing import Dict, Any, List, Optional, Tuple
import re
from datetime import datetime, timedelta
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.ensemble import IsolationForest
from scipy import stats

from .utils.logger import ETLLogger, log_execution_time, log_data_info, ProgressLogger
from .utils.config import ProcessingConfig


class DataTransformer:
    """Data transformation class for cleaning and preprocessing data."""
    
    def __init__(self, config: ProcessingConfig):
        """
        Initialize data transformer.
        
        Args:
            config: Processing configuration
        """
        self.config = config
        self.logger = ETLLogger.get_logger()
        self.transformation_log = []
        self.data_quality_report = {}
    
    @log_execution_time
    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Main transformation method that applies all transformations.
        
        Args:
            df: Input DataFrame
            
        Returns:
            Transformed DataFrame
        """
        self.logger.info("Starting data transformation pipeline")
        log_data_info(df, "Pre-transformation")
        
        # Create a copy to avoid modifying original data
        transformed_df = df.copy()
        
        # Apply transformations in sequence
        with ProgressLogger("Data transformation", 8) as progress:
            
            # 1. Clean column names
            transformed_df = self._clean_column_names(transformed_df)
            progress.update()
            
            # 2. Handle missing values
            transformed_df = self._handle_missing_values(transformed_df)
            progress.update()
            
            # 3. Remove duplicates
            if self.config.remove_duplicates:
                transformed_df = self._remove_duplicates(transformed_df)
            progress.update()
            
            # 4. Standardize data types
            transformed_df = self._standardize_data_types(transformed_df)
            progress.update()
            
            # 5. Handle date columns
            transformed_df = self._process_date_columns(transformed_df)
            progress.update()
            
            # 6. Handle outliers
            if self.config.handle_outliers:
                transformed_df = self._handle_outliers(transformed_df)
            progress.update()
            
            # 7. Create derived features
            transformed_df = self._create_derived_features(transformed_df)
            progress.update()
            
            # 8. Final data quality checks
            self._perform_quality_checks(transformed_df)
            progress.update()
        
        log_data_info(transformed_df, "Post-transformation")
        self.logger.info("Data transformation pipeline completed")
        
        return transformed_df
    
    def _clean_column_names(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Clean and standardize column names.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with cleaned column names
        """
        original_columns = df.columns.tolist()
        
        # Clean column names
        cleaned_columns = []
        for col in df.columns:
            # Convert to lowercase and replace spaces/special chars with underscores
            clean_col = re.sub(r'[^\w\s]', '', str(col).lower())
            clean_col = re.sub(r'\s+', '_', clean_col)
            clean_col = re.sub(r'_+', '_', clean_col)  # Remove multiple underscores
            clean_col = clean_col.strip('_')  # Remove leading/trailing underscores
            
            # Ensure column name doesn't start with number
            if clean_col and clean_col[0].isdigit():
                clean_col = f"col_{clean_col}"
            
            # Handle empty column names
            if not clean_col:
                clean_col = f"unnamed_column_{len(cleaned_columns)}"
            
            cleaned_columns.append(clean_col)
        
        # Handle duplicate column names
        seen = {}
        final_columns = []
        for col in cleaned_columns:
            if col in seen:
                seen[col] += 1
                final_columns.append(f"{col}_{seen[col]}")
            else:
                seen[col] = 0
                final_columns.append(col)
        
        df.columns = final_columns
        
        self.transformation_log.append({
            'step': 'clean_column_names',
            'original_columns': original_columns,
            'cleaned_columns': final_columns
        })
        
        self.logger.info(f"Cleaned {len(df.columns)} column names")
        return df
    
    def _handle_missing_values(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Handle missing values based on column types and patterns.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with missing values handled
        """
        missing_info = {}
        
        for col in df.columns:
            missing_count = df[col].isnull().sum()
            missing_percentage = (missing_count / len(df)) * 100
            
            if missing_count > 0:
                missing_info[col] = {
                    'count': missing_count,
                    'percentage': missing_percentage
                }
                
                # Handle based on column type and missing percentage
                if missing_percentage > 80:
                    # Drop columns with excessive missing values
                    df = df.drop(columns=[col])
                    self.logger.warning(f"Dropped column '{col}' with {missing_percentage:.1f}% missing values")
                    
                elif df[col].dtype in ['object', 'category']:
                    # Fill categorical columns with mode or 'Unknown'
                    if df[col].mode().empty:
                        fill_value = 'Unknown'
                    else:
                        fill_value = df[col].mode().iloc[0]
                    df[col] = df[col].fillna(fill_value)
                    
                elif pd.api.types.is_numeric_dtype(df[col]):
                    # Fill numeric columns with median for skewed data, mean for normal
                    if abs(df[col].skew()) > 1:  # Skewed data
                        fill_value = df[col].median()
                    else:  # Normal distribution
                        fill_value = df[col].mean()
                    df[col] = df[col].fillna(fill_value)
                    
                elif pd.api.types.is_datetime64_any_dtype(df[col]):
                    # Fill datetime columns with forward fill then backward fill
                    df[col] = df[col].fillna(method='ffill').fillna(method='bfill')
        
        self.transformation_log.append({
            'step': 'handle_missing_values',
            'missing_info': missing_info
        })
        
        total_missing = sum(info['count'] for info in missing_info.values())
        self.logger.info(f"Handled {total_missing} missing values across {len(missing_info)} columns")
        
        return df
    
    def _remove_duplicates(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Remove duplicate rows.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with duplicates removed
        """
        initial_count = len(df)
        
        # Remove exact duplicates
        df = df.drop_duplicates()
        
        # Remove duplicates based on key columns (if identifiable)
        key_columns = self._identify_key_columns(df)
        if key_columns:
            df = df.drop_duplicates(subset=key_columns, keep='first')
        
        removed_count = initial_count - len(df)
        
        self.transformation_log.append({
            'step': 'remove_duplicates',
            'initial_count': initial_count,
            'final_count': len(df),
            'removed_count': removed_count,
            'key_columns': key_columns
        })
        
        self.logger.info(f"Removed {removed_count} duplicate rows")
        return df
    
    def _identify_key_columns(self, df: pd.DataFrame) -> List[str]:
        """
        Identify potential key columns based on naming patterns.
        
        Args:
            df: Input DataFrame
            
        Returns:
            List of potential key column names
        """
        key_patterns = [
    r'.*id', r'^id.*', r'.*_id', r'.*key', r'^key.*',
    r'.*number', r'.*code', r'transaction.*'
]

        
        key_columns = []
        for col in df.columns:
            for pattern in key_patterns:
                if re.match(pattern, col.lower()):
                    key_columns.append(col)
                    break
        
        return key_columns
    
    def _standardize_data_types(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Standardize data types based on content analysis.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with standardized data types
        """
        type_changes = {}
        
        for col in df.columns:
            original_type = str(df[col].dtype)
            
            # Skip if already processed or if column has too many nulls
            if df[col].isnull().sum() / len(df) > 0.5:
                continue
            
            # Try to convert to more appropriate types
            if df[col].dtype == 'object':
                # Try to convert to numeric
                numeric_converted = pd.to_numeric(df[col], errors='coerce')
                if numeric_converted.notna().sum() / len(df) > 0.8:  # 80% successfully converted
                    df[col] = numeric_converted
                    type_changes[col] = {'from': original_type, 'to': str(df[col].dtype)}
                    continue
                
                # Try to convert to datetime
                if self._looks_like_datetime(df[col]):
                    try:
                        df[col] = pd.to_datetime(df[col], errors='coerce', infer_datetime_format=True)
                        type_changes[col] = {'from': original_type, 'to': str(df[col].dtype)}
                        continue
                    except:
                        pass
                
                # Convert to category if low cardinality
                if df[col].nunique() / len(df) < 0.1 and df[col].nunique() < 50:
                    df[col] = df[col].astype('category')
                    type_changes[col] = {'from': original_type, 'to': 'category'}
            
            # Convert float to int if no decimal places
            elif df[col].dtype == 'float64':
                if df[col].notna().all() and (df[col] == df[col].astype(int)).all():
                    df[col] = df[col].astype('Int64')  # Nullable integer
                    type_changes[col] = {'from': original_type, 'to': 'Int64'}
        
        self.transformation_log.append({
            'step': 'standardize_data_types',
            'type_changes': type_changes
        })
        
        self.logger.info(f"Changed data types for {len(type_changes)} columns")
        return df
    
    def _looks_like_datetime(self, series: pd.Series) -> bool:
        """
        Check if a series looks like it contains datetime values.
        
        Args:
            series: Pandas Series
            
        Returns:
            True if series looks like datetime
        """
        sample = series.dropna().astype(str).head(100)
        
        # Common datetime patterns
        datetime_patterns = [
            r'\d{4}-\d{2}-\d{2}',  # YYYY-MM-DD
            r'\d{2}/\d{2}/\d{4}',  # MM/DD/YYYY
            r'\d{2}-\d{2}-\d{4}',  # MM-DD-YYYY
            r'\d{4}/\d{2}/\d{2}',  # YYYY/MM/DD
        ]
        
        matches = 0
        for value in sample:
            for pattern in datetime_patterns:
                if re.search(pattern, str(value)):
                    matches += 1
                    break
        
        return matches / len(sample) > 0.7  # 70% match threshold
    
    def _process_date_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Process and enhance date columns.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with processed date columns
        """
        date_columns = df.select_dtypes(include=['datetime64']).columns
        
        for col in date_columns:
            # Extract date components
            df[f'{col}_year'] = df[col].dt.year
            df[f'{col}_month'] = df[col].dt.month
            df[f'{col}_day'] = df[col].dt.day
            df[f'{col}_weekday'] = df[col].dt.weekday
            df[f'{col}_quarter'] = df[col].dt.quarter
            
            # Create categorical features
            df[f'{col}_month_name'] = df[col].dt.month_name()
            df[f'{col}_weekday_name'] = df[col].dt.day_name()
            
            # Business day indicators
            df[f'{col}_is_weekend'] = df[col].dt.weekday >= 5
            df[f'{col}_is_month_start'] = df[col].dt.is_month_start
            df[f'{col}_is_month_end'] = df[col].dt.is_month_end
        
        self.transformation_log.append({
            'step': 'process_date_columns',
            'processed_columns': list(date_columns)
        })
        
        if len(date_columns) > 0:
            self.logger.info(f"Enhanced {len(date_columns)} date columns with derived features")
        
        return df
    
    def _handle_outliers(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Detect and handle outliers in numeric columns.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with outliers handled
        """
        numeric_columns = df.select_dtypes(include=[np.number]).columns
        outlier_info = {}
        
        for col in numeric_columns:
            if df[col].isnull().all():
                continue
                
            initial_count = len(df)
            
            if self.config.outlier_method == 'iqr':
                Q1 = df[col].quantile(0.25)
                Q3 = df[col].quantile(0.75)
                IQR = Q3 - Q1
                lower_bound = Q1 - 1.5 * IQR
                upper_bound = Q3 + 1.5 * IQR
                
                outlier_mask = (df[col] < lower_bound) | (df[col] > upper_bound)
                
            elif self.config.outlier_method == 'zscore':
                z_scores = np.abs(stats.zscore(df[col].dropna()))
                outlier_mask = z_scores > 3
                
            elif self.config.outlier_method == 'isolation_forest':
                isolation_forest = IsolationForest(contamination=0.1, random_state=42)
                outlier_scores = isolation_forest.fit_predict(df[[col]].dropna())
                outlier_mask = outlier_scores == -1
            
            else:
                continue
            
            outlier_count = outlier_mask.sum()
            
            if outlier_count > 0:
                # Cap outliers instead of removing (preserve data)
                if self.config.outlier_method == 'iqr':
                    df.loc[df[col] < lower_bound, col] = lower_bound
                    df.loc[df[col] > upper_bound, col] = upper_bound
                else:
                    # For other methods, cap at 95th and 5th percentiles
                    lower_cap = df[col].quantile(0.05)
                    upper_cap = df[col].quantile(0.95)
                    df[col] = df[col].clip(lower=lower_cap, upper=upper_cap)
                
                outlier_info[col] = {
                    'method': self.config.outlier_method,
                    'count': outlier_count,
                    'percentage': (outlier_count / initial_count) * 100
                }
        
        self.transformation_log.append({
            'step': 'handle_outliers',
            'outlier_info': outlier_info
        })
        
        total_outliers = sum(info['count'] for info in outlier_info.values())
        if total_outliers > 0:
            self.logger.info(f"Handled {total_outliers} outliers across {len(outlier_info)} columns")
        
        return df
    
    def _create_derived_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Create meaningful derived features from existing data.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with additional derived features
        """
        derived_features = []
        
        # Revenue/Sales related features
        if 'quantity' in df.columns and 'price_per_unit' in df.columns:
            if 'total_amount' not in df.columns:
                df['total_amount'] = df['quantity'] * df['price_per_unit']
                derived_features.append('total_amount')
            
            # Average order value per customer
            if 'customer_id' in df.columns:
                customer_aov = df.groupby('customer_id')['total_amount'].mean()
                df['customer_avg_order_value'] = df['customer_id'].map(customer_aov)
                derived_features.append('customer_avg_order_value')
                
                # Customer transaction frequency
                customer_freq = df.groupby('customer_id').size()
                df['customer_transaction_count'] = df['customer_id'].map(customer_freq)
                derived_features.append('customer_transaction_count')
        
        # Time-based features
        date_cols = df.select_dtypes(include=['datetime64']).columns
        if len(date_cols) > 0:
            main_date_col = date_cols[0]  # Use first date column
            
            # Days since first transaction
            min_date = df[main_date_col].min()
            df['days_since_first_transaction'] = (df[main_date_col] - min_date).dt.days
            derived_features.append('days_since_first_transaction')
            
            # Recency features (days since last transaction per customer)
            if 'customer_id' in df.columns:
                customer_last_transaction = df.groupby('customer_id')[main_date_col].max()
                max_date = df[main_date_col].max()
                df['customer_recency_days'] = df['customer_id'].map(
                    customer_last_transaction.apply(lambda x: (max_date - x).days)
                )
                derived_features.append('customer_recency_days')
        
        # Category-based features
        if 'product_category' in df.columns:
            # Category popularity (number of transactions per category)
            category_counts = df['product_category'].value_counts()
            df['category_popularity_rank'] = df['product_category'].map(
                category_counts.rank(ascending=False)
            )
            derived_features.append('category_popularity_rank')
        
        # Customer segmentation features
        if 'age' in df.columns:
            # Age groups
            df['age_group'] = pd.cut(
                df['age'], 
                bins=[0, 25, 35, 50, 65, 100], 
                labels=['18-25', '26-35', '36-50', '51-65', '65+']
            )
            derived_features.append('age_group')
        
        # Price-based features
        if 'total_amount' in df.columns:
            # Price quartiles
            df['price_quartile'] = pd.qcut(
                df['total_amount'], 
                q=4, 
                labels=['Low', 'Medium', 'High', 'Premium']
            )
            derived_features.append('price_quartile')
            
            # High-value transaction indicator
            high_value_threshold = df['total_amount'].quantile(0.8)
            df['is_high_value_transaction'] = df['total_amount'] > high_value_threshold
            derived_features.append('is_high_value_transaction')
        
        self.transformation_log.append({
            'step': 'create_derived_features',
            'created_features': derived_features
        })
        
        self.logger.info(f"Created {len(derived_features)} derived features")
        return df
    
    def _perform_quality_checks(self, df: pd.DataFrame) -> None:
        """
        Perform comprehensive data quality checks.
        
        Args:
            df: DataFrame to check
        """
        quality_report = {
            'timestamp': datetime.now().isoformat(),
            'row_count': len(df),
            'column_count': len(df.columns),
            'memory_usage_mb': df.memory_usage(deep=True).sum() / (1024**2),
            'data_types': df.dtypes.value_counts().to_dict(),
            'missing_values': df.isnull().sum().to_dict(),
            'duplicate_rows': df.duplicated().sum(),
            'numeric_columns': len(df.select_dtypes(include=[np.number]).columns),
            'categorical_columns': len(df.select_dtypes(include=['object', 'category']).columns),
            'datetime_columns': len(df.select_dtypes(include=['datetime64']).columns)
        }
        
        # Check for potential issues
        issues = []
        
        # High null percentage
        total_cells = len(df) * len(df.columns)
        null_percentage = (df.isnull().sum().sum() / total_cells) * 100
        if null_percentage > 10:
            issues.append(f"High null percentage: {null_percentage:.1f}%")
        
        # Columns with all same values
        constant_cols = [col for col in df.columns if df[col].nunique() <= 1]
        if constant_cols:
            issues.append(f"Constant value columns: {constant_cols}")
        
        # Very low cardinality in numeric columns
        numeric_cols = df.select_dtypes(include=[np.number]).columns
        low_cardinality_numeric = [
            col for col in numeric_cols 
            if df[col].nunique() < 5 and len(df) > 100
        ]
        if low_cardinality_numeric:
            issues.append(f"Low cardinality numeric columns: {low_cardinality_numeric}")
        
        quality_report['issues'] = issues
        quality_report['quality_score'] = self._calculate_quality_score(df)
        
        self.data_quality_report = quality_report
        
        self.logger.info(f"Data quality check completed. Score: {quality_report['quality_score']:.2f}/10")
        if issues:
            self.logger.warning(f"Quality issues found: {len(issues)} issues")
    
    def _calculate_quality_score(self, df: pd.DataFrame) -> float:
        """
        Calculate overall data quality score (0-10).
        
        Args:
            df: DataFrame to score
            
        Returns:
            Quality score between 0 and 10
        """
        score = 10.0
        
        # Deduct for missing values
        total_cells = len(df) * len(df.columns)
        null_percentage = (df.isnull().sum().sum() / total_cells) * 100
        score -= min(null_percentage / 10, 3)  # Max 3 points deduction
        
        # Deduct for duplicates
        duplicate_percentage = (df.duplicated().sum() / len(df)) * 100
        score -= min(duplicate_percentage / 10, 2)  # Max 2 points deduction
        
        # Deduct for constant columns
        constant_cols = [col for col in df.columns if df[col].nunique() <= 1]
        score -= min(len(constant_cols) * 0.5, 2)  # Max 2 points deduction
        
        # Bonus for good data type distribution
        type_variety = len(df.dtypes.unique())
        if type_variety >= 3:
            score += 0.5
        
        return max(0, min(10, score))
    
    def get_transformation_summary(self) -> Dict[str, Any]:
        """
        Get summary of all transformations performed.
        
        Returns:
            Dictionary with transformation summary
        """
        return {
            'transformation_log': self.transformation_log,
            'data_quality_report': self.data_quality_report,
            'config_used': {
                'remove_duplicates': self.config.remove_duplicates,
                'handle_outliers': self.config.handle_outliers,
                'outlier_method': self.config.outlier_method,
                'date_format': self.config.date_format
            }
        }