#!/usr/bin/env python3
"""
Main entry point for the Retail Sales ETL Pipeline.
"""

import sys
import argparse
from pathlib import Path
import json
from datetime import datetime

# Add src directory to Python path
sys.path.insert(0, str(Path(__file__).parent / 'src'))

# Now import our modules
try:
    from src.pipeline import ETLPipeline, PipelineMonitor, run_etl_pipeline
    from src.utils.logger import ETLLogger
except ImportError as e:
    print(f"❌ Import Error: {e}")
    print("Please ensure the project structure is set up correctly:")
    print("  src/")
    print("  ├── pipeline.py")
    print("  ├── extract.py") 
    print("  ├── transform.py")
    print("  ├── load.py")
    print("  └── utils/")
    print("      ├── __init__.py")
    print("      ├── config.py")
    print("      ├── database.py")
    print("      └── logger.py")
    sys.exit(1)


def setup_directories():
    """Create necessary directories if they don't exist."""
    directories = [
        'data/raw',
        'data/processed', 
        'logs',
        'reports',
        'config'
    ]
    
    for directory in directories:
        Path(directory).mkdir(parents=True, exist_ok=True)


def run_pipeline_command(args):
    """Run the ETL pipeline."""
    print("🚀 Starting Retail Sales ETL Pipeline")
    print("=" * 60)
    
    try:
        # Setup directories
        setup_directories()
        
        # Run pipeline
        results = run_etl_pipeline(
            config_path=args.config,
            source_override=args.source
        )
        
        # Display results
        print("\n✅ Pipeline Execution Completed Successfully!")
        print(f"📊 Records Processed: {results['data_summary']['records_loaded']:,}")
        print(f"⏱️  Total Duration: {results['duration_seconds']:.2f} seconds")
        print(f"🆔 Pipeline ID: {results['pipeline_id']}")
        
        # Show output locations
        if 'load' in results['stages'] and 'outputs' in results['stages']['load']:
            outputs = results['stages']['load']['outputs']
            print("\n📁 Output Locations:")
            
            if 'database' in outputs:
                print(f"   📊 Database: Table loaded successfully")
            
            if 'files' in outputs:
                for file_format, file_info in outputs['files'].items():
                    if file_info.get('success'):
                        print(f"   📄 {file_format.upper()}: {file_info['file_path']}")
        
        return 0
        
    except Exception as e:
        print(f"\n❌ Pipeline execution failed: {str(e)}")
        return 1


def monitor_command(args):
    """Monitor pipeline executions."""
    print("📈 ETL Pipeline Monitoring")
    print("=" * 40)
    
    try:
        monitor = PipelineMonitor()
        
        # Get execution summary
        summary = monitor.get_execution_summary(days=args.days)
        
        print(f"\n📊 Execution Summary (Last {args.days} days):")
        print(f"   Total Executions: {summary['total_executions']}")
        print(f"   Successful: {summary['successful_executions']}")
        print(f"   Failed: {summary['failed_executions']}")
        
        if summary['total_executions'] > 0:
            print(f"   Success Rate: {summary['success_rate']:.1f}%")
            print(f"   Average Duration: {summary['average_duration_seconds']:.1f}s")
            print(f"   Average Records: {summary['average_records_processed']:,.0f}")
        
        # Show recent executions
        if args.recent:
            recent_executions = monitor.get_recent_executions(days=args.days)
            
            if recent_executions:
                print(f"\n📋 Recent Executions:")
                for i, execution in enumerate(recent_executions[:args.recent]):
                    status_icon = "✅" if execution['status'] == 'SUCCESS' else "❌"
                    records = execution.get('data_summary', {}).get('records_loaded', 0)
                    duration = execution.get('duration_seconds', 0)
                    start_time = execution.get('start_time', '').split('T')[0]  # Just date part
                    
                    print(f"   {status_icon} {start_time} - {records:,} records ({duration:.1f}s)")
        
        return 0
        
    except Exception as e:
        print(f"\n❌ Monitoring failed: {str(e)}")
        return 1


def test_command(args):
    """Test pipeline configuration and connectivity."""
    print("🧪 Testing ETL Pipeline Configuration")
    print("=" * 45)
    
    try:
        # Setup directories
        setup_directories()
        
        # Check if config file exists
        config_path = Path(args.config)
        if not config_path.exists():
            print(f"⚠️  Config file not found: {config_path}")
            print("Creating default config file...")
            
            # Create config directory
            config_path.parent.mkdir(parents=True, exist_ok=True)
            
            # Create default config
            default_config = """# ETL Pipeline Configuration

# Data Sources
data_sources:
  input_file: "data/raw/retail_sales_data.xlsx"
  sheet_name: "Sales"  # null for all sheets or specific sheet name
  
# Data Processing
processing:
  chunk_size: 10000
  date_format: "%Y-%m-%d"
  remove_duplicates: true
  handle_outliers: true
  outlier_method: "iqr"  # 'iqr', 'zscore', or 'isolation_forest'

# Database Configuration
database:
  type: "sqlite"  # 'sqlite' or 'postgresql'
  sqlite:
    path: "data/processed/retail_sales.db"
    table_name: "sales_transactions"

# Output Options
output:
  export_csv: true
  export_parquet: true
  csv_path: "data/processed/sales_clean.csv"
  parquet_path: "data/processed/sales_clean.parquet"

# Logging Configuration
logging:
  level: "INFO"  # DEBUG, INFO, WARNING, ERROR, CRITICAL
  format: "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
  file_path: "logs/etl_pipeline.log"
  max_file_size_mb: 10
  backup_count: 5
"""
            
            with open(config_path, 'w') as f:
                f.write(default_config)
            
            print(f"✅ Created default config: {config_path}")
        
        # Initialize pipeline
        pipeline = ETLPipeline(args.config)
        
        # Test configuration
        print("✅ Configuration loaded successfully")
        
        print("\n🎉 Basic tests passed! Try running: python main.py run")
        return 0
        
    except Exception as e:
        print(f"\n❌ Configuration test failed: {str(e)}")
        print("Please check that all files are in the correct locations.")
        return 1


def init_command(args):
    """Initialize a new ETL project."""
    print("🏗️  Initializing ETL Pipeline Project")
    print("=" * 45)
    
    try:
        # Setup directories
        setup_directories()
        print("✅ Created project directories")
        
        # Create default configuration
        config_path = Path("config/config.yaml")
        if not config_path.exists():
            default_config = """# ETL Pipeline Configuration

# Data Sources
data_sources:
  input_file: "data/raw/retail_sales_data.xlsx"
  sheet_name: null  # null for all sheets or specific sheet name
  
# Data Processing
processing:
  chunk_size: 10000
  date_format: "%Y-%m-%d"
  remove_duplicates: true
  handle_outliers: true
  outlier_method: "iqr"  # 'iqr', 'zscore', or 'isolation_forest'

# Database Configuration
database:
  type: "sqlite"  # 'sqlite' or 'postgresql'
  sqlite:
    path: "data/processed/retail_sales.db"
    table_name: "sales_transactions"

# Output Options
output:
  export_csv: true
  export_parquet: true
  csv_path: "data/processed/sales_clean.csv"
  parquet_path: "data/processed/sales_clean.parquet"

# Logging Configuration
logging:
  level: "INFO"  # DEBUG, INFO, WARNING, ERROR, CRITICAL
  format: "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
  file_path: "logs/etl_pipeline.log"
  max_file_size_mb: 10
  backup_count: 5
"""
            with open(config_path, 'w') as f:
                f.write(default_config)
            print("✅ Created default configuration file")
        else:
            print("⚠️  Configuration file already exists")
        
        # Create __init__.py files
        init_files = [
            'src/__init__.py',
            'src/utils/__init__.py',
            'tests/__init__.py'
        ]
        
        for init_file in init_files:
            init_path = Path(init_file)
            init_path.parent.mkdir(parents=True, exist_ok=True)
            if not init_path.exists():
                init_path.touch()
        
        print("✅ Created __init__.py files")
        
        print("\n🎉 ETL Pipeline project initialized successfully!")
        print("📝 Next steps:")
        print("   1. Organize your files in the correct directory structure")
        print("   2. Run 'python main.py test' to verify setup")
        print("   3. Run 'python main.py run' to execute the pipeline")
        
        return 0
        
    except Exception as e:
        print(f"\n❌ Initialization failed: {str(e)}")
        return 1


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Retail Sales ETL Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py init                    # Initialize new project
  python main.py test                    # Test configuration
  python main.py run                     # Run ETL pipeline
  python main.py monitor                 # View execution summary
        """
    )
    
    # Global arguments
    parser.add_argument(
        '--config', '-c', 
        default='config/config.yaml',
        help='Path to configuration file'
    )
    
    # Subcommands
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # Init command
    init_parser = subparsers.add_parser('init', help='Initialize new ETL project')
    init_parser.set_defaults(func=init_command)
    
    # Test command  
    test_parser = subparsers.add_parser('test', help='Test pipeline configuration')
    test_parser.set_defaults(func=test_command)
    
    # Run command
    run_parser = subparsers.add_parser('run', help='Execute ETL pipeline')
    run_parser.add_argument('--source', '-s', help='Override source file path')
    run_parser.set_defaults(func=run_pipeline_command)
    
    # Monitor command
    monitor_parser = subparsers.add_parser('monitor', help='Monitor pipeline executions')
    monitor_parser.add_argument('--days', '-d', type=int, default=7, help='Days to analyze')
    monitor_parser.add_argument('--recent', '-r', type=int, default=10, help='Number of recent executions to show')
    monitor_parser.set_defaults(func=monitor_command)
    
    # Parse arguments
    args = parser.parse_args()
    
    # Show help if no command provided
    if not args.command:
        parser.print_help()
        return 1
    
    # Execute command
    try:
        return args.func(args)
    except KeyboardInterrupt:
        print("\n\n⚠️  Operation cancelled by user")
        return 1
    except Exception as e:
        print(f"\n❌ Unexpected error: {str(e)}")
        return 1


if __name__ == '__main__':
    exit_code = main()
    sys.exit(exit_code)