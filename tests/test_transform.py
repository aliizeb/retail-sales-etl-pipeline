"""
Unit tests for the transformation module.
"""

import pytest
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import sys
from pathlib import Path

# Add src directory to path
sys.path.insert(0, str(Path(__file__).parent.parent / 'src'))

from src.transform import DataTransformer
from src.utils.config import ProcessingConfig


@pytest.fixture
def sample_data():
    """Create sample data for testing."""
    np.random.seed(42)
    
    data = {
        'Transaction ID': ['TXN001', 'TXN002', 'TXN003', 'TXN002', 'TXN004'],  # Duplicate TXN002
        'Date': ['2024-01-15', '2024-01-16', '2024-01-17', '2024-01-16', '2024-01-18'],
        'Customer ID': ['CUST001', 'CUST002', None, 'CUST002', 'CUST003'],  # Missing value
        'Gender': ['Male', 'Female', 'Male', 'Female', 'Male'],
        'Age': [25, 35, 45, 35, 55],
        'Product Category': ['Electronics', 'Clothing', 'Electronics', 'Clothing', 'Books'],
        'Quantity': [2, 1, 3, 1, 2],
        'Price per Unit': [99.99, 49.99, 199.99, 49.99, 19.99],
        'Total Amount': [199.98, 49.99, 599.97, 49.99, 39.98]
    }
    
    df = pd.DataFrame(data)
    
    # Add some outliers
    df.loc[len(df)] = ['TXN005', '2024-01-19', 'CUST004', 'Female', 25, 'Electronics', 1, 99999.99, 99999.99]  # Price outlier
    
    return df


@pytest.fixture
def processing_config():
    """Create processing configuration for testing."""
    return ProcessingConfig(
        chunk_size=1000,
        date_format="%Y-%m-%d",
        remove_duplicates=True,
        handle_outliers=True,
        outlier_method='iqr'
    )


@pytest.fixture
def transformer(processing_config):
    """Create DataTransformer instance."""
    return DataTransformer(processing_config)


class TestDataTransformer:
    """Test cases for DataTransformer."""
    
    def test_clean_column_names(self, transformer, sample_data):
        """Test column name cleaning."""
        # Create DataFrame with messy column names
        messy_df = sample_data.copy()
        messy_df.columns