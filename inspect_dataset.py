#!/usr/bin/env python3
"""
Dataset Inspector for Kaggle Online Sales Dataset
Run this script to analyze your dataset structure and generate the proper configuration.
"""

import pandas as pd
import numpy as np
from pathlib import Path
import os

def inspect_dataset():
    """Inspect the Kaggle online sales dataset and show its structure."""
    
    # Look for CSV files in data/raw directory
    raw_data_dir = Path("data/raw")
    
    if not raw_data_dir.exists():
        print("❌ data/raw directory not found!")
        print("Please create the directory and place your CSV file there.")
        return
    
    # Find CSV files
    csv_files = list(raw_data_dir.glob("*.csv"))
    
    if not csv_files:
        print("❌ No CSV files found in data/raw directory!")
        print("Please place your Kaggle dataset CSV file in data/raw/")
        return
    
    print("📁 Found CSV files:")
    for i, file in enumerate(csv_files):
        print(f"   {i+1}. {file.name} ({file.stat().st_size / 1024:.1f} KB)")
    
    # Use the first CSV file or let user choose
    if len(csv_files) == 1:
        selected_file = csv_files[0]
        print(f"\n🎯 Analyzing: {selected_file.name}")
    else:
        try:
            choice = int(input(f"\nEnter file number to analyze (1-{len(csv_files)}): ")) - 1
            selected_file = csv_files[choice]
        except (ValueError, IndexError):
            selected_file = csv_files[0]
            print(f"Using first file: {selected_file.name}")
    
    try:
        # Read the dataset
        print(f"\n📊 Loading dataset: {selected_file.name}")
        df = pd.read_csv(selected_file)
        
        # Basic information
        print(f"\n✅ Dataset loaded successfully!")
        print(f"📏 Shape: {df.shape[0]:,} rows × {df.shape[1]} columns")
        print(f"💾 Memory usage: {df.memory_usage(deep=True).sum() / 1024**2:.2f} MB")
        
        # Column information
        print(f"\n📋 COLUMN ANALYSIS:")
        print("=" * 80)
        
        for i, col in enumerate(df.columns, 1):
            dtype = df[col].dtype
            null_count = df[col].isnull().sum()
            null_pct = (null_count / len(df)) * 100
            unique_count = df[col].nunique()
            
            # Sample values (non-null)
            sample_values = df[col].dropna().head(3).tolist()
            sample_str = ", ".join([str(v)[:30] + "..." if len(str(v)) > 30 else str(v) for v in sample_values])
            
            print(f"{i:2d}. {col}")
            print(f"    Type: {dtype} | Nulls: {null_count} ({null_pct:.1f}%) | Unique: {unique_count}")
            print(f"    Sample: {sample_str}")
            print()
        
        # Identify key columns
        print("\n🔍 KEY COLUMN IDENTIFICATION:")
        print("=" * 50)
        
        # ID columns
        id_columns = []
        for col in df.columns:
            col_lower = col.lower()
            if any(keyword in col_lower for keyword in ['id', 'number', 'code', 'key']):
                id_columns.append(col)
        
        if id_columns:
            print(f"🆔 Potential ID columns: {', '.join(id_columns)}")
        
        # Date columns
        date_columns = []
        for col in df.columns:
            col_lower = col.lower()
            if any(keyword in col_lower for keyword in ['date', 'time', 'created', 'updated']):
                date_columns.append(col)
                # Try to parse as date
                try:
                    pd.to_datetime(df[col].dropna().head(100))
                    print(f"📅 Date column found: {col} (parseable)")
                except:
                    print(f"📅 Potential date column: {col} (needs format check)")
        
        # Amount/Price columns
        amount_columns = []
        for col in df.columns:
            col_lower = col.lower()
            if any(keyword in col_lower for keyword in ['amount', 'price', 'total', 'revenue', 'cost', 'value']):
                amount_columns.append(col)
        
        if amount_columns:
            print(f"💰 Amount/Price columns: {', '.join(amount_columns)}")
        
        # Category columns
        category_columns = []
        for col in df.columns:
            col_lower = col.lower()
            if any(keyword in col_lower for keyword in ['category', 'type', 'class', 'group']):
                category_columns.append(col)
        
        if category_columns:
            print(f"📂 Category columns: {', '.join(category_columns)}")
        
        # Generate suggested configuration
        print("\n⚙️  SUGGESTED CONFIGURATION:")
        print("=" * 50)
        
        suggested_config = f"""
# Update your config/config.yaml with these settings:

data_sources:
  input_file: "data/raw/{selected_file.name}"
  sheet_name: null

quality_checks:
  max_null_percentage: 0.15
  min_records: 100
  required_columns:"""
        
        # Add required columns based on analysis
        essential_cols = []
        if id_columns:
            essential_cols.append(id_columns[0])
        if date_columns:
            essential_cols.append(date_columns[0])
        if amount_columns:
            essential_cols.append(amount_columns[0])
        
        for col in essential_cols:
            suggested_config += f'\n    - "{col}"'
        
        print(suggested_config)
        
        # Show data sample
        print(f"\n📋 FIRST 5 ROWS PREVIEW:")
        print("=" * 50)
        print(df.head().to_string())
        
        # Data quality assessment
        print(f"\n🔍 DATA QUALITY ASSESSMENT:")
        print("=" * 50)
        
        total_cells = df.shape[0] * df.shape[1]
        null_cells = df.isnull().sum().sum()
        null_percentage = (null_cells / total_cells) * 100
        
        print(f"📊 Overall null percentage: {null_percentage:.2f}%")
        print(f"🔄 Duplicate rows: {df.duplicated().sum()}")
        
        # Columns with high null rates
        high_null_cols = df.columns[df.isnull().sum() / len(df) > 0.2].tolist()
        if high_null_cols:
            print(f"⚠️  Columns with >20% nulls: {', '.join(high_null_cols)}")
        
        # Numeric column stats
        numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
        if numeric_cols:
            print(f"\n📈 NUMERIC COLUMNS SUMMARY:")
            print(df[numeric_cols].describe())
        
        print(f"\n🎉 Dataset analysis complete!")
        print(f"📝 Next steps:")
        print(f"   1. Update config/config.yaml with the suggested settings above")
        print(f"   2. Run: python main.py test")
        print(f"   3. Run: python main.py run")
        
    except Exception as e:
        print(f"\n❌ Error analyzing dataset: {str(e)}")
        print("Please check that your CSV file is valid and not corrupted.")

if __name__ == "__main__":
    inspect_dataset()