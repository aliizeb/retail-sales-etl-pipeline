"""
Main ETL pipeline orchestrator.
Coordinates the Extract, Transform, and Load processes.
"""

import pandas as pd
from typing import Dict, Any, Optional
from typing import List
from datetime import datetime, timedelta
import json
from pathlib import Path

from .extract import DataExtractor
from .transform import DataTransformer
from .load import DataLoader
from .utils.config import get_config, ConfigManager
from .utils.logger import ETLLogger, log_execution_time, ProgressLogger
from .utils.database import DatabaseManager


class ETLPipeline:
    """Main ETL pipeline orchestrator."""
    
    def __init__(self, config_path: Optional[str] = None):
        """
        Initialize ETL pipeline.
        
        Args:
            config_path: Path to configuration file
        """
        # Load configuration
        if config_path:
            from .utils.config import initialize_config
            self.config_manager = initialize_config(config_path)
        else:
            self.config_manager = get_config()
        
        # Initialize logger
        log_config = self.config_manager.get('logging', {})
        from .utils.logger import ETLLogger as LoggerClass
        LoggerClass(log_config)
        self.logger = ETLLogger.get_logger()
        
        # Initialize pipeline components
        self.extractor = None
        self.transformer = None
        self.loader = None
        
        # Pipeline state
        self.pipeline_id = f"etl_run_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        self.execution_metadata = {}
        
        self.logger.info(f"ETL Pipeline initialized with ID: {self.pipeline_id}")
    
    @log_execution_time
    def run(self, source_override: Optional[str] = None) -> Dict[str, Any]:
        """
        Execute the complete ETL pipeline.
        
        Args:
            source_override: Override source file path
            
        Returns:
            Dictionary with pipeline execution results
        """
        self.logger.info("=" * 80)
        self.logger.info(f"Starting ETL Pipeline Execution - ID: {self.pipeline_id}")
        self.logger.info("=" * 80)
        
        pipeline_start_time = datetime.now()
        
        try:
            # Validate configuration
            self.config_manager.validate_config()
            
            # Initialize components
            self._initialize_components(source_override)
            
            # Execute pipeline stages
            with ProgressLogger("ETL Pipeline", 3) as progress:
                
                # Stage 1: Extract
                extracted_data = self._execute_extract_stage()
                progress.update()
                
                # Stage 2: Transform
                transformed_data = self._execute_transform_stage(extracted_data)
                progress.update()
                
                # Stage 3: Load
                load_results = self._execute_load_stage(transformed_data)
                progress.update()
            
            # Generate pipeline results
            pipeline_end_time = datetime.now()
            pipeline_duration = (pipeline_end_time - pipeline_start_time).total_seconds()
            
            results = {
                'pipeline_id': self.pipeline_id,
                'status': 'SUCCESS',
                'start_time': pipeline_start_time.isoformat(),
                'end_time': pipeline_end_time.isoformat(),
                'duration_seconds': pipeline_duration,
                'stages': {
                    'extract': self.execution_metadata.get('extract', {}),
                    'transform': self.execution_metadata.get('transform', {}),
                    'load': load_results
                },
                'data_summary': {
                    'records_extracted': len(extracted_data) if extracted_data is not None else 0,
                    'records_transformed': len(transformed_data) if transformed_data is not None else 0,
                    'records_loaded': load_results.get('record_count', 0)
                }
            }
            
            # Save execution report
            self._save_execution_report(results)
            
            self.logger.info("=" * 80)
            self.logger.info(f"ETL Pipeline Completed Successfully in {pipeline_duration:.2f} seconds")
            self.logger.info(f"Records processed: {results['data_summary']['records_loaded']}")
            self.logger.info("=" * 80)
            
            return results
            
        except Exception as e:
            pipeline_end_time = datetime.now()
            pipeline_duration = (pipeline_end_time - pipeline_start_time).total_seconds()
            
            error_results = {
                'pipeline_id': self.pipeline_id,
                'status': 'FAILED',
                'start_time': pipeline_start_time.isoformat(),
                'end_time': pipeline_end_time.isoformat(),
                'duration_seconds': pipeline_duration,
                'error': str(e),
                'error_stage': self._determine_error_stage()
            }
            
            self.logger.error("=" * 80)
            self.logger.error(f"ETL Pipeline Failed after {pipeline_duration:.2f} seconds")
            self.logger.error(f"Error: {str(e)}")
            self.logger.error("=" * 80)
            
            # Save error report
            self._save_execution_report(error_results)
            
            raise
    
    def _initialize_components(self, source_override: Optional[str] = None) -> None:
        """Initialize ETL components with configuration."""
        
        # Data source configuration
        data_source_config = self.config_manager.get_data_source_config()
        if source_override:
            data_source_config.input_file = source_override
        
        # Processing configuration
        processing_config = self.config_manager.get_processing_config()
        
        # Database configuration
        database_config = self.config_manager.get_database_config()
        
        # Initialize components
        self.extractor = DataExtractor(data_source_config)
        self.transformer = DataTransformer(processing_config)
        self.loader = DataLoader(database_config)
        
        self.logger.info("Pipeline components initialized successfully")
    
    @log_execution_time
    def _execute_extract_stage(self) -> pd.DataFrame:
        """Execute the extraction stage."""
        self.logger.info("Starting EXTRACT stage")
        
        try:
            # Extract data
            extracted_data = self.extractor.extract()
            
            # Get data profile
            data_profile = self.extractor.get_data_profile()
            
            # Validate extracted data
            required_columns = self.config_manager.get('quality_checks.required_columns', [])
            validation_results = self.extractor.validate_extracted_data(required_columns)
            
            if not validation_results['valid']:
                raise ValueError(f"Data validation failed: {validation_results['errors']}")
            
            # Store execution metadata
            self.execution_metadata['extract'] = {
                'status': 'SUCCESS',
                'records_extracted': len(extracted_data),
                'data_profile': data_profile,
                'validation_results': validation_results
            }
            
            self.logger.info(f"EXTRACT stage completed: {len(extracted_data)} records extracted")
            return extracted_data
            
        except Exception as e:
            self.execution_metadata['extract'] = {
                'status': 'FAILED',
                'error': str(e)
            }
            self.logger.error(f"EXTRACT stage failed: {e}")
            raise
    
    @log_execution_time
    def _execute_transform_stage(self, data: pd.DataFrame) -> pd.DataFrame:
        """Execute the transformation stage."""
        self.logger.info("Starting TRANSFORM stage")
        
        try:
            # Transform data
            transformed_data = self.transformer.transform(data)
            
            # Get transformation summary
            transformation_summary = self.transformer.get_transformation_summary()
            
            # Perform quality checks
            quality_checks = self.config_manager.get('quality_checks', {})
            validation_results = self._validate_transformed_data(transformed_data, quality_checks)
            
            if not validation_results['valid']:
                self.logger.warning(f"Data quality issues found: {validation_results['warnings']}")
                if validation_results.get('critical_errors'):
                    raise ValueError(f"Critical data quality errors: {validation_results['critical_errors']}")
            
            # Store execution metadata
            self.execution_metadata['transform'] = {
                'status': 'SUCCESS',
                'records_transformed': len(transformed_data),
                'transformation_summary': transformation_summary,
                'validation_results': validation_results
            }
            
            self.logger.info(f"TRANSFORM stage completed: {len(transformed_data)} records processed")
            return transformed_data
            
        except Exception as e:
            self.execution_metadata['transform'] = {
                'status': 'FAILED',
                'error': str(e)
            }
            self.logger.error(f"TRANSFORM stage failed: {e}")
            raise
    
    @log_execution_time
    def _execute_load_stage(self, data: pd.DataFrame) -> Dict[str, Any]:
        """Execute the load stage."""
        self.logger.info("Starting LOAD stage")
        
        try:
            # Get export options from configuration
            output_config = self.config_manager.get('output', {})
            export_options = {
                'export_csv': output_config.get('export_csv', False),
                'export_parquet': output_config.get('export_parquet', False),
                'csv_path': output_config.get('csv_path'),
                'parquet_path': output_config.get('parquet_path')
            }
            
            # Load data
            load_results = self.loader.load(data, export_options=export_options)
            
            # Add stage status
            load_results['status'] = 'SUCCESS'
            
            self.logger.info(f"LOAD stage completed: {load_results['record_count']} records loaded")
            return load_results
            
        except Exception as e:
            error_results = {
                'status': 'FAILED',
                'error': str(e)
            }
            self.logger.error(f"LOAD stage failed: {e}")
            raise
    
    def _validate_transformed_data(self, data: pd.DataFrame, 
                                 quality_checks: Dict[str, Any]) -> Dict[str, Any]:
        """
        Validate transformed data against quality requirements.
        
        Args:
            data: Transformed DataFrame
            quality_checks: Quality check configuration
            
        Returns:
            Dictionary with validation results
        """
        validation_results = {
            'valid': True,
            'warnings': [],
            'critical_errors': [],
            'checks_performed': []
        }
        
        # Check minimum record count
        min_records = quality_checks.get('min_records', 0)
        if len(data) < min_records:
            validation_results['critical_errors'].append(
                f"Insufficient records: {len(data)} < {min_records}"
            )
            validation_results['valid'] = False
        
        validation_results['checks_performed'].append(
            f"Minimum records check: {len(data)} >= {min_records}"
        )
        
        # Check maximum null percentage
        max_null_pct = quality_checks.get('max_null_percentage', 1.0)
        total_cells = len(data) * len(data.columns)
        null_cells = data.isnull().sum().sum()
        null_percentage = null_cells / total_cells if total_cells > 0 else 0
        
        if null_percentage > max_null_pct:
            validation_results['critical_errors'].append(
                f"Excessive null values: {null_percentage:.3f} > {max_null_pct}"
            )
            validation_results['valid'] = False
        elif null_percentage > max_null_pct * 0.8:  # Warning threshold
            validation_results['warnings'].append(
                f"High null values: {null_percentage:.3f}"
            )
        
        validation_results['checks_performed'].append(
            f"Null percentage check: {null_percentage:.3f} <= {max_null_pct}"
        )
        
        # Check required columns
        required_columns = quality_checks.get('required_columns', [])
        missing_columns = set(required_columns) - set(data.columns)
        if missing_columns:
            validation_results['critical_errors'].append(
                f"Missing required columns: {missing_columns}"
            )
            validation_results['valid'] = False
        
        validation_results['checks_performed'].append(
            f"Required columns check: {len(missing_columns)} missing"
        )
        
        return validation_results
    
    def _determine_error_stage(self) -> str:
        """Determine which stage the error occurred in."""
        if 'extract' not in self.execution_metadata:
            return 'extract'
        elif self.execution_metadata['extract']['status'] == 'FAILED':
            return 'extract'
        elif 'transform' not in self.execution_metadata:
            return 'transform'
        elif self.execution_metadata['transform']['status'] == 'FAILED':
            return 'transform'
        else:
            return 'load'
    
    def _save_execution_report(self, results: Dict[str, Any]) -> None:
        """
        Save pipeline execution report to file.
        
        Args:
            results: Pipeline execution results
        """
        try:
            # Create reports directory
            reports_dir = Path("reports")
            reports_dir.mkdir(exist_ok=True)
            
            # Generate report filename
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            report_filename = f"etl_execution_report_{timestamp}.json"
            report_path = reports_dir / report_filename
            
            # Add configuration info to report
            results['configuration'] = {
                'data_source': self.config_manager.get('data_sources', {}),
                'processing': self.config_manager.get('processing', {}),
                'database': {
                    'type': self.config_manager.get('database.type'),
                    'table_name': self.config_manager.get_database_config().sqlite_table or 
                                self.config_manager.get_database_config().pg_table
                },
                'quality_checks': self.config_manager.get('quality_checks', {})
            }
            
            # Save report
            with open(report_path, 'w', encoding='utf-8') as f:
                json.dump(results, f, indent=2, ensure_ascii=False, default=str)
            
            self.logger.info(f"Execution report saved: {report_path}")
            
        except Exception as e:
            self.logger.error(f"Failed to save execution report: {e}")
    
    def get_pipeline_status(self) -> Dict[str, Any]:
        """
        Get current pipeline status and metrics.
        
        Returns:
            Dictionary with pipeline status
        """
        return {
            'pipeline_id': self.pipeline_id,
            'components_initialized': {
                'extractor': self.extractor is not None,
                'transformer': self.transformer is not None,
                'loader': self.loader is not None
            },
            'execution_metadata': self.execution_metadata,
            'configuration_valid': True  # Assume valid if we got this far
        }
    
    def run_data_quality_assessment(self, table_name: str = None) -> Dict[str, Any]:
        """
        Run comprehensive data quality assessment on loaded data.
        
        Args:
            table_name: Table to assess (uses configured table if None)
            
        Returns:
            Dictionary with quality assessment results
        """
        if not self.loader:
            raise ValueError("Pipeline not initialized. Run pipeline first.")
        
        try:
            self.logger.info("Running data quality assessment")
            
            # Get table statistics
            stats = self.loader.get_load_statistics(table_name)
            
            # Get data quality report from transformer if available
            transform_quality = {}
            if self.transformer:
                transform_summary = self.transformer.get_transformation_summary()
                transform_quality = transform_summary.get('data_quality_report', {})
            
            # Combine results
            quality_assessment = {
                'assessment_timestamp': datetime.now().isoformat(),
                'table_statistics': stats,
                'transformation_quality': transform_quality,
                'pipeline_id': self.pipeline_id
            }
            
            # Calculate overall quality score
            quality_score = self._calculate_overall_quality_score(quality_assessment)
            quality_assessment['overall_quality_score'] = quality_score
            
            self.logger.info(f"Data quality assessment completed. Score: {quality_score:.2f}/10")
            
            return quality_assessment
            
        except Exception as e:
            self.logger.error(f"Data quality assessment failed: {e}")
            return {'error': str(e), 'assessment_timestamp': datetime.now().isoformat()}
    
    def _calculate_overall_quality_score(self, assessment: Dict[str, Any]) -> float:
        """
        Calculate overall data quality score based on various metrics.
        
        Args:
            assessment: Quality assessment data
            
        Returns:
            Quality score between 0 and 10
        """
        score = 10.0
        
        # Get transformation quality score if available
        transform_quality = assessment.get('transformation_quality', {})
        if 'quality_score' in transform_quality:
            transform_score = transform_quality['quality_score']
            score = (score + transform_score) / 2  # Average with transform score
        
        # Check table statistics
        table_stats = assessment.get('table_statistics', {})
        table_info = table_stats.get('table_info', {})
        
        # Deduct for low record count
        record_count = table_info.get('row_count', 0)
        if record_count < 100:
            score -= 2
        elif record_count < 1000:
            score -= 1
        
        # Check for successful load
        load_metadata = table_stats.get('load_metadata', {})
        if load_metadata.get('validation', {}).get('overall_success') is False:
            score -= 3
        
        return max(0, min(10, score))
    
    def schedule_pipeline(self, schedule_type: str = 'daily', 
                         schedule_time: str = '02:00') -> Dict[str, Any]:
        """
        Set up pipeline scheduling (conceptual - would integrate with actual scheduler).
        
        Args:
            schedule_type: Type of schedule ('daily', 'weekly', 'monthly')
            schedule_time: Time to run (HH:MM format)
            
        Returns:
            Dictionary with scheduling information
        """
        schedule_info = {
            'pipeline_id': self.pipeline_id,
            'schedule_type': schedule_type,
            'schedule_time': schedule_time,
            'created_at': datetime.now().isoformat(),
            'status': 'scheduled'
        }
        
        self.logger.info(f"Pipeline scheduled: {schedule_type} at {schedule_time}")
        
        # In a real implementation, this would integrate with:
        # - Apache Airflow
        # - Cron jobs
        # - Cloud scheduling services (AWS EventBridge, Azure Logic Apps, etc.)
        
        return schedule_info
    
    def cleanup_resources(self) -> None:
        """Clean up pipeline resources."""
        try:
            if self.loader:
                self.loader.close()
            
            self.logger.info("Pipeline resources cleaned up successfully")
            
        except Exception as e:
            self.logger.error(f"Error cleaning up pipeline resources: {e}")
    
    def __enter__(self):
        """Context manager entry."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.cleanup_resources()


def run_etl_pipeline(config_path: str = None, source_override: str = None) -> Dict[str, Any]:
    """
    Convenience function to run the ETL pipeline.
    
    Args:
        config_path: Path to configuration file
        source_override: Override source file path
        
    Returns:
        Pipeline execution results
    """
    with ETLPipeline(config_path) as pipeline:
        return pipeline.run(source_override)


class PipelineMonitor:
    """Monitor and analyze ETL pipeline executions."""
    
    def __init__(self, reports_dir: str = "reports"):
        """
        Initialize pipeline monitor.
        
        Args:
            reports_dir: Directory containing execution reports
        """
        self.reports_dir = Path(reports_dir)
        self.logger = ETLLogger.get_logger()
    
    def get_recent_executions(self, days: int = 7) -> List[Dict[str, Any]]:
        """
        Get recent pipeline executions.
        
        Args:
            days: Number of days to look back
            
        Returns:
            List of execution reports
        """
        cutoff_date = datetime.now() - timedelta(days=days)
        recent_reports = []
        
        if not self.reports_dir.exists():
            return recent_reports
        
        for report_file in self.reports_dir.glob("etl_execution_report_*.json"):
            try:
                with open(report_file, 'r', encoding='utf-8') as f:
                    report = json.load(f)
                
                # Parse execution date from report
                start_time = datetime.fromisoformat(report['start_time'])
                
                if start_time >= cutoff_date:
                    recent_reports.append(report)
                    
            except Exception as e:
                self.logger.warning(f"Could not parse report {report_file}: {e}")
        
        # Sort by start time (most recent first)
        recent_reports.sort(key=lambda x: x['start_time'], reverse=True)
        
        return recent_reports
    
    def get_execution_summary(self, days: int = 30) -> Dict[str, Any]:
        """
        Get summary of pipeline executions over specified period.
        
        Args:
            days: Number of days to analyze
            
        Returns:
            Execution summary statistics
        """
        executions = self.get_recent_executions(days)
        
        if not executions:
            return {
                'period_days': days,
                'total_executions': 0,
                'message': 'No executions found'
            }
        
        # Calculate statistics
        successful = [e for e in executions if e['status'] == 'SUCCESS']
        failed = [e for e in executions if e['status'] == 'FAILED']
        
        avg_duration = sum(e['duration_seconds'] for e in executions) / len(executions)
        avg_records = sum(
            e.get('data_summary', {}).get('records_loaded', 0) 
            for e in successful
        ) / len(successful) if successful else 0
        
        summary = {
            'period_days': days,
            'total_executions': len(executions),
            'successful_executions': len(successful),
            'failed_executions': len(failed),
            'success_rate': len(successful) / len(executions) * 100,
            'average_duration_seconds': avg_duration,
            'average_records_processed': avg_records,
            'last_execution': executions[0] if executions else None
        }
        
        return summary