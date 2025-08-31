# 🛒 Retail Sales ETL Pipeline

A comprehensive, production-ready ETL (Extract, Transform, Load) pipeline built with Python for processing retail sales data. This project demonstrates advanced data engineering practices, quality assurance, and modern pipeline architecture suitable for enterprise environments.

[![Python](https://img.shields.io/badge/Python-3.8%2B-blue.svg)](https://www.python.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/Tests-Passing-brightgreen.svg)](tests/)
[![Code Style](https://img.shields.io/badge/Code%20Style-Black-black.svg)](https://black.readthedocs.io/)

## 🎯 Project Overview

This ETL pipeline processes retail sales data through a complete data workflow:
- **Extracts** data from Excel/CSV files with robust error handling
- **Transforms** data with comprehensive cleaning and feature engineering
- **Loads** processed data into SQLite/PostgreSQL databases and exports to multiple formats
- **Monitors** pipeline execution with detailed logging and quality metrics
- **Visualizes** data insights through interactive dashboards

## 🏗️ Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│     EXTRACT     │───▶│    TRANSFORM    │───▶│      LOAD       │
│                 │    │                 │    │                 │
│ • Excel/CSV     │    │ • Data Cleaning │    │ • SQLite/Postgres│
│ • Data Profile  │    │ • Feature Eng.  │    │ • CSV/Parquet   │
│ • Validation    │    │ • Quality Check │    │ • Data Validation│
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                    ORCHESTRATION & MONITORING                    │
│  • Pipeline Coordination  • Logging  • Error Handling  • Metrics│
└─────────────────────────────────────────────────────────────────┘
```

## ✨ Key Features

### 🔄 **Extract**
- ✅ Multi-format support (Excel, CSV, JSON)
- ✅ Automatic data type inference
- ✅ Configurable source parameters
- ✅ Comprehensive data profiling
- ✅ Built-in data validation
- ✅ Sample data generation for demos

### 🛠️ **Transform**
- ✅ Smart column name standardization
- ✅ Intelligent missing value handling
- ✅ Duplicate detection and removal
- ✅ Outlier detection (IQR, Z-score, Isolation Forest)
- ✅ Feature engineering and derived columns
- ✅ Data quality scoring
- ✅ Comprehensive transformation logging

### 💾 **Load**
- ✅ SQLite and PostgreSQL support
- ✅ Idempotent operations (no duplicate loads)
- ✅ Multiple export formats (CSV, Parquet, Excel, JSON)
- ✅ Incremental and full load strategies
- ✅ Post-load data validation
- ✅ Performance optimization with chunking

### 🎛️ **Production Features**
- ✅ YAML-based configuration management
- ✅ Comprehensive logging with rotation
- ✅ Unit testing with pytest
- ✅ Error handling and recovery
- ✅ Pipeline monitoring and reporting
- ✅ Data lineage tracking
- ✅ Command-line interface

## 🚀 Quick Start

### 1. **Clone and Setup**
```bash
git clone <repository-url>
cd retail_sales_etl_pipeline
pip install -r requirements.txt
```

### 2. **Initialize Project**
```bash
python main.py init
```

### 3. **Configure Settings**
Edit `config/config.yaml` with your preferences:
```yaml
data_sources:
  input_file: "data/raw/your_data.xlsx"
  
database:
  type: "sqlite"  # or "postgresql"
  
processing:
  remove_duplicates: true
  handle_outliers: true
```

### 4. **Test Configuration**
```bash
python main.py test
```

### 5. **Run ETL Pipeline**
```bash
python main.py run
```

### 6. **Monitor Results**
```bash
python main.py monitor
```

## 📊 Demo & Visualization

Launch the interactive Jupyter notebook:
```bash
jupyter notebook notebooks/etl_demo.ipynb
```

The demo includes:
- **Data quality assessment** with visualizations
- **Transformation impact** analysis
- **Sales performance dashboard** with interactive charts
- **Customer segmentation** analysis
- **Pipeline monitoring** metrics

## 📁 Project Structure

```
retail_sales_etl_pipeline/
├── 📊 data/
│   ├── raw/                    # Source data files
│   └── processed/              # Cleaned data outputs
├── 🔧 src/
│   ├── extract.py              # Data extraction logic
│   ├── transform.py            # Data transformation
│   ├── load.py                 # Data loading
│   ├── pipeline.py             # Main orchestrator
│   └── utils/
│       ├── config.py           # Configuration management
│       ├── database.py         # Database utilities
│       └── logger.py           # Logging system
├── ⚙️ config/
│   └── config.yaml             # Main configuration
├── 🧪 tests/
│   ├── test_extract.py
│   ├── test_transform.py
│   └── test_load.py
├── 📓 notebooks/
│   └── etl_demo.ipynb          # Interactive demo
├── 📋 logs/                    # Execution logs
├── 📊 reports/                 # Pipeline reports
├── 🐍 main.py                 # CLI entry point
├── 📦 requirements.txt         # Dependencies
└── 📖 README.md               # This file
```

## 🛠️ Technology Stack

### **Core Technologies**
- **Python 3.8+** - Main programming language
- **Pandas** - Data manipulation and analysis
- **NumPy** - Numerical computations
- **SQLAlchemy** - Database ORM

### **Data Processing**
- **openpyxl** - Excel file processing
- **PyYAML** - Configuration management
- **scikit-learn** - Machine learning utilities
- **scipy** - Statistical functions

### **Storage & Export**
- **SQLite** - Lightweight database (default)
- **PostgreSQL** - Production database option
- **Parquet** - Columnar storage format
- **pyarrow** - Arrow ecosystem integration

### **Visualization & Analysis**
- **matplotlib** - Static plotting
- **seaborn** - Statistical visualizations
- **plotly** - Interactive dashboards
- **Jupyter** - Interactive notebooks

### **Development & Testing**
- **pytest** - Unit testing framework
- **black** - Code formatting
- **flake8** - Code linting

## ⚙️ Configuration Options

The pipeline is highly configurable through `config/config.yaml`:

```yaml
# Data Sources
data_sources:
  input_file: "data/raw/sales_data.xlsx"
  sheet_name: "Sales"  # null for all sheets

# Processing Options
processing:
  remove_duplicates: true
  handle_outliers: true
  outlier_method: "iqr"  # 'iqr', 'zscore', 'isolation_forest'
  chunk_size: 10000

# Database Configuration
database:
  type: "sqlite"  # or "postgresql"
  sqlite:
    path: "data/processed/sales.db"
    table_name: "sales_transactions"

# Quality Checks
quality_checks:
  max_null_percentage: 0.05
  min_records: 100
  required_columns:
    - "Transaction ID"
    - "Customer ID"
    - "Total Amount"

# Output Options
output:
  export_csv: true
  export_parquet: true
  csv_path: "data/processed/sales_clean.csv"
  parquet_path: "data/processed/sales_clean.parquet"
```

## 🧪 Testing

Run the comprehensive test suite:

```bash
# Run all tests
pytest

# Run with coverage report
pytest --cov=src tests/

# Run specific test file
pytest tests/test_transform.py

# Run with verbose output
pytest -v
```

**Test Coverage:**
- ✅ Data extraction validation
- ✅ Transformation logic verification
- ✅ Data loading integrity checks
- ✅ Configuration management
- ✅ Error handling scenarios
- ✅ Edge cases and boundary conditions

## 📈 Monitoring & Observability

The pipeline includes comprehensive monitoring:

### **Execution Metrics**
- Pipeline success/failure rates
- Processing duration tracking
- Record count validation
- Data quality scoring

### **Logging**
- Structured logging with rotation
- Configurable log levels
- Performance metrics
- Error tracking and reporting

### **Reports**
- Detailed execution reports (JSON)
- Data lineage documentation
- Quality assessment results
- Pipeline performance analytics

## 🎯 Use Cases

This ETL pipeline is ideal for:

### **Business Analytics**
- Sales performance analysis
- Customer segmentation
- Product performance tracking
- Revenue trend analysis

### **Data Engineering**
- Portfolio project demonstration
- Interview preparation
- Learning ETL best practices
- Production pipeline template

### **Enterprise Integration**
- Data warehouse loading
- Business intelligence preparation
- Data lake ingestion
- Real-time analytics preparation

## 🔧 Command Line Interface

The pipeline includes a comprehensive CLI:

```bash
# Available Commands
python main.py init                    # Initialize new project
python main.py test                    # Test configuration
python main.py run                     # Execute ETL pipeline
python main.py run --source data.csv  # Run with custom source
python main.py monitor                 # View execution summary
python main.py monitor --recent 5     # Show recent executions
python main.py visualize              # Generate visualizations

# Options
--config, -c    # Specify config file path
--source, -s    # Override source data file
--days, -d      # Number of days for monitoring
--recent, -r    # Number of recent executions to show
```

## 🚀 Production Deployment

### **Scheduling Options**
- **Cron Jobs** - Traditional Unix scheduling
- **Apache Airflow** - Workflow orchestration
- **Azure Data Factory** - Cloud-native ETL
- **AWS Glue** - Serverless data integration

### **Scaling Considerations**
- Implement parallel processing for large datasets
- Use distributed computing (Spark/Dask) for big data
- Configure database connection pooling
- Set up monitoring alerts and notifications

### **Security Best Practices**
- Use environment variables for sensitive configuration
- Implement database connection encryption
- Set up proper access controls and permissions
- Regular security audits and dependency updates

## 📊 Sample Output

After running the pipeline, you'll see:

```
🚀 Starting Retail Sales ETL Pipeline
=====================================
✅ Configuration validated
✅ EXTRACT completed: 10,847 records extracted
✅ TRANSFORM completed: 10,502 records processed
✅ LOAD completed: 10,502 records loaded

📊 Pipeline Summary:
   • Duration: 23.4 seconds
   • Data Quality Score: 8.7/10
   • Records Processed: 10,502
   • Success Rate: 100%

📁 Outputs Created:
   ✅ Database: sales_transactions table
   ✅ CSV: data/processed/sales_clean.csv (2.3 MB)
   ✅ Parquet: data/processed/sales_clean.parquet (1.1 MB)
```

## 🤝 Contributing

We welcome contributions! Please see our contributing guidelines:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Make your changes with proper tests
4. Commit your changes (`git commit -m 'Add amazing feature'`)
5. Push to the branch (`git push origin feature/amazing-feature`)
6. Open a Pull Request

### **Development Setup**
```bash
# Install development dependencies
pip install -r requirements-dev.txt

# Set up pre-commit hooks
pre-commit install

# Run code formatting
black src/ tests/
isort src/ tests/

# Run linting
flake8 src/ tests/
```

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 👨‍💼 Professional Use

This project demonstrates:
- **Production-ready code** with comprehensive error handling
- **Modern data engineering practices** and design patterns
- **Enterprise-grade logging** and monitoring
- **Comprehensive testing** and quality assurance
- **Professional documentation** and code organization
- **Scalable architecture** suitable for production environments

Perfect for:
- 📋 **Portfolio projects** for data engineering roles
- 🎯 **Interview preparation** and technical discussions
- 🏢 **Enterprise templates** for production ETL pipelines
- 📚 **Learning resource** for ETL best practices

## 📞 Support

For questions, issues, or suggestions:
- 🐛 **Issues**: [GitHub Issues](../../issues)
- 💬 **Discussions**: [GitHub Discussions](../../discussions)
- 📧 **Email**: [Contact Information]
- 📖 **Documentation**: [Project Wiki](../../wiki)

---

<div align="center">

**⭐ If this project helped you, please star it on GitHub! ⭐**

*Built with ❤️ for the data engineering community*

</div>