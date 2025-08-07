from typing import List, Dict, Any, Optional
from core.models import ClassifiedTask, GeneratedScript, TaskType
from utils.logger import bteq_logger
from utils.helpers import sanitize_filename, create_task_id
import re
import sqlparse

class SQLGenerator:
    """Generator for SQL script files"""
    
    def __init__(self):
        self.teradata_to_standard_mapping = {
            'BTEQ': '',  # Remove BTEQ-specific syntax
            'ET': '',    # End transaction
            'BT': '',    # Begin transaction
            'COLLECT STATISTICS': 'ANALYZE TABLE',
            'MULTISET': '',  # Teradata-specific, remove
            'SET TABLE': 'ANALYZE TABLE',
        }
    
    async def generate_sql_script(self, task: ClassifiedTask, request_id: str) -> GeneratedScript:
        """Generate SQL script for a classified task"""
        
        bteq_logger.debug("SQLGenerator", "generation_start", 
                         f"Generating SQL script for task {task.name}", 
                         {"task_id": task.id, "task_type": task.task_type.value}, 
                         request_id)
        
        try:
            # Extract and clean SQL from the original block
            sql_content = self._extract_clean_sql(task.original_block.content)
            
            # Apply Teradata to standard SQL transformations
            sql_content = self._convert_teradata_syntax(sql_content)
            
            # Add parameterization
            sql_content = self._parameterize_sql(sql_content, task.parameters)
            
            # Add error handling and logging
            sql_content = self._add_sql_enhancements(sql_content, task)
            
            # Generate filename
            filename = self._generate_sql_filename(task)
            
            script = GeneratedScript(
                task_id=task.id,
                script_type="sql",
                filename=filename,
                content=sql_content,
                metadata={
                    "original_sql_count": len(task.original_block.sql_statements),
                    "converted_syntax": True,
                    "parameterized": True,
                    "enhanced": True,
                    "dependencies": task.dependencies
                }
            )
            
            bteq_logger.debug("SQLGenerator", "generation_complete", 
                            f"Generated SQL script {filename}", 
                            {"script_id": script.id, "content_length": len(sql_content)}, 
                            request_id)
            
            return script
            
        except Exception as e:
            bteq_logger.error("SQLGenerator", "generation_error", 
                            f"SQL script generation failed: {str(e)}", 
                            {"task_id": task.id, "error": str(e)}, request_id)
            raise
    
    def _extract_clean_sql(self, content: str) -> str:
        """Extract and clean SQL from BTEQ content"""
        lines = content.split('\n')
        sql_lines = []
        
        for line in lines:
            line = line.strip()
            
            # Skip BTEQ commands and comments
            if (line.startswith('.') or 
                line.startswith('--') or 
                not line):
                continue
            
            sql_lines.append(line)
        
        return '\n'.join(sql_lines)
    
    def _convert_teradata_syntax(self, sql: str) -> str:
        """Convert Teradata-specific syntax to standard SQL"""
        
        converted_sql = sql
        
        # Apply mappings
        for teradata_syntax, standard_syntax in self.teradata_to_standard_mapping.items():
            converted_sql = re.sub(
                rf'\b{re.escape(teradata_syntax)}\b', 
                standard_syntax, 
                converted_sql, 
                flags=re.IGNORECASE
            )
        
        # Handle specific Teradata patterns
        
        # Convert QUAL function to standard SQL
        converted_sql = re.sub(
            r'\bQUAL\s*\(\s*([^)]+)\s*\)', 
            r'EXTRACT(QUALIFIER FROM \1)', 
            converted_sql, 
            flags=re.IGNORECASE
        )
        
        # Convert LOCKING ROW FOR ACCESS
        converted_sql = re.sub(
            r'\bLOCKING\s+ROW\s+FOR\s+ACCESS\b', 
            '', 
            converted_sql, 
            flags=re.IGNORECASE
        )
        
        # Convert VOLATILE tables
        converted_sql = re.sub(
            r'\bCREATE\s+VOLATILE\s+TABLE\b', 
            'CREATE TEMPORARY TABLE', 
            converted_sql, 
            flags=re.IGNORECASE
        )
        
        return converted_sql.strip()
    
    def _parameterize_sql(self, sql: str, parameters: Dict[str, Any]) -> str:
        """Add parameterization to SQL"""
        
        parameterized_sql = sql
        
        # Add common parameters header
        param_header = """-- SQL Parameters
-- This script supports the following parameters:
-- {{ params.execution_date }} - Airflow execution date
-- {{ params.dag_run_id }} - Airflow DAG run ID
-- {{ ds }} - Execution date as string (YYYY-MM-DD)
-- {{ ds_nodash }} - Execution date without dashes (YYYYMMDD)

"""
        
        # Replace common date patterns with Airflow macros
        parameterized_sql = re.sub(
            r'\bcurrent_date\b', 
            "DATE('{{ ds }}')", 
            parameterized_sql, 
            flags=re.IGNORECASE
        )
        
        parameterized_sql = re.sub(
            r'\bcurrent_timestamp\b', 
            "'{{ ts }}'", 
            parameterized_sql, 
            flags=re.IGNORECASE
        )
        
        # Add parameters from task metadata
        if 'file_path' in parameters:
            param_header += f"-- File path: {parameters['file_path']}\n"
        
        if 'database' in parameters:
            param_header += f"-- Database: {parameters['database']}\n"
        
        return param_header + "\n" + parameterized_sql
    
    def _add_sql_enhancements(self, sql: str, task: ClassifiedTask) -> str:
        """Add error handling and logging enhancements"""
        
        enhanced_sql = f"""-- Generated SQL Script for Task: {task.name}
-- Task ID: {task.id}
-- Original Task Type: {task.task_type.value}
-- Generated by BTEQ-to-Airflow Translator

-- Error handling and transaction management
BEGIN;

-- Set session parameters
SET statement_timeout = '1h';
SET lock_timeout = '30min';

-- Main SQL content
{sql}

-- Commit transaction
COMMIT;

-- Log completion (this would be handled by Airflow)
-- INSERT INTO airflow_task_logs (task_id, execution_date, status, message)
-- VALUES ('{{ task.task_id }}', '{{ ds }}', 'SUCCESS', 'Task completed successfully');
"""
        
        return enhanced_sql
    
    def _generate_sql_filename(self, task: ClassifiedTask) -> str:
        """Generate appropriate filename for SQL script"""
        base_name = sanitize_filename(task.name)
        return f"{base_name}.sql"