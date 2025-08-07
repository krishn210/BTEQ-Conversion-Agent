from typing import List, Dict, Any, Optional
from core.models import ClassifiedTask, GeneratedScript, TaskType
from utils.logger import bteq_logger
from utils.helpers import sanitize_filename
import re

class PythonGenerator:
    """Generator for Python script files"""
    
    def __init__(self):
        self.template_imports = """import logging
import sys
from datetime import datetime
from typing import Dict, Any, Optional
import pandas as pd
import psycopg2
from sqlalchemy import create_engine
"""
    
    async def generate_python_script(self, task: ClassifiedTask, request_id: str) -> GeneratedScript:
        """Generate Python script for a classified task"""
        
        bteq_logger.debug("PythonGenerator", "generation_start", 
                         f"Generating Python script for task {task.name}", 
                         {"task_id": task.id, "task_type": task.task_type.value}, 
                         request_id)
        
        try:
            if task.task_type == TaskType.DATA_MOVEMENT:
                content = self._generate_data_movement_script(task)
            elif task.task_type == TaskType.CONTROL_FLOW:
                content = self._generate_control_flow_script(task)
            elif task.task_type == TaskType.LOGGING:
                content = self._generate_logging_script(task)
            else:
                content = self._generate_generic_script(task)
            
            filename = self._generate_python_filename(task)
            
            script = GeneratedScript(
                task_id=task.id,
                script_type="python",
                filename=filename,
                content=content,
                metadata={
                    "script_purpose": task.task_type.value,
                    "has_error_handling": True,
                    "has_logging": True,
                    "airflow_compatible": True
                }
            )
            
            bteq_logger.debug("PythonGenerator", "generation_complete", 
                            f"Generated Python script {filename}", 
                            {"script_id": script.id, "content_length": len(content)}, 
                            request_id)
            
            return script
            
        except Exception as e:
            bteq_logger.error("PythonGenerator", "generation_error", 
                            f"Python script generation failed: {str(e)}", 
                            {"task_id": task.id, "error": str(e)}, request_id)
            raise
    
    def _generate_data_movement_script(self, task: ClassifiedTask) -> str:
        """Generate Python script for data movement tasks"""
        
        metadata = task.parameters
        is_import = '.import' in task.original_block.content.lower()
        file_path = metadata.get('file_path', '/tmp/input_data.txt')
        
        if is_import:
            script_content = self.template_imports + """

def import_data(**context):
    \"\"\"
    Import data operation converted from BTEQ .IMPORT command
    Task: """ + task.name + """
    Original command: """ + str(task.original_block.command_type) + """
    \"\"\"
    
    logger = logging.getLogger(__name__)
    
    try:
        # Get Airflow context
        execution_date = context['execution_date']
        dag_run_id = context['dag_run'].run_id
        
        logger.info("Starting data import for task """ + task.name + """")
        logger.info(f"Execution date: {execution_date}")
        
        # Connection parameters (should be configured in Airflow connections)
        conn_id = context.get('params', {}).get('conn_id', 'teradata_default')
        
        # File parameters
        source_file = \"""" + file_path + """\"
        table_name = context.get('params', {}).get('table_name', 'imported_data')
        
        # Import logic
        logger.info(f"Importing from file: {source_file}")
        logger.info(f"Target table: {table_name}")
        
        # Read data (example with pandas)
        if source_file.endswith('.csv'):
            df = pd.read_csv(source_file)
        else:
            # Handle other formats
            with open(source_file, 'r') as f:
                # Custom parsing logic here
                pass
        
        # Connect to database and insert
        engine = create_engine(f"postgresql://{conn_id}")
        df.to_sql(table_name, engine, if_exists='append', index=False)
        
        logger.info(f"Successfully imported {len(df)} rows")
        
        return {"status": "success", "rows_imported": len(df)}
        
    except Exception as e:
        logger.error(f"Data import failed: {str(e)}")
        raise

if __name__ == "__main__":
    # For testing purposes
    import_data()
"""
        else:  # Export
            script_content = self.template_imports + """

def export_data(**context):
    \"\"\"
    Export data operation converted from BTEQ .EXPORT command
    Task: """ + task.name + """
    Original command: """ + str(task.original_block.command_type) + """
    \"\"\"
    
    logger = logging.getLogger(__name__)
    
    try:
        # Get Airflow context
        execution_date = context['execution_date']
        dag_run_id = context['dag_run'].run_id
        
        logger.info("Starting data export for task """ + task.name + """")
        
        # Connection and file parameters
        conn_id = context.get('params', {}).get('conn_id', 'teradata_default')
        output_file = \"""" + file_path + """\"
        
        # Query to export (this would come from associated SQL)
        query = context.get('params', {}).get('query', 'SELECT * FROM source_table')
        
        logger.info(f"Exporting to file: {output_file}")
        logger.info(f"Query: {query[:100]}...")
        
        # Connect and execute query
        engine = create_engine(f"postgresql://{conn_id}")
        df = pd.read_sql(query, engine)
        
        # Write to file
        if output_file.endswith('.csv'):
            df.to_csv(output_file, index=False)
        else:
            # Handle other formats
            with open(output_file, 'w') as f:
                # Custom formatting logic here
                df.to_string(f, index=False)
        
        logger.info(f"Successfully exported {len(df)} rows")
        
        return {"status": "success", "rows_exported": len(df)}
        
    except Exception as e:
        logger.error(f"Data export failed: {str(e)}")
        raise

if __name__ == "__main__":
    # For testing purposes
    export_data()
"""
        
        return script_content
    
    def _generate_control_flow_script(self, task: ClassifiedTask) -> str:
        """Generate Python script for control flow tasks"""
        
        script_content = self.template_imports + """

def control_flow_logic(**context):
    \"\"\"
    Control flow logic converted from BTEQ control commands
    Task: """ + task.name + """
    Original command: """ + str(task.original_block.command_type) + """
    \"\"\"
    
    logger = logging.getLogger(__name__)
    
    try:
        # Get Airflow context
        task_instance = context['task_instance']
        dag_run = context['dag_run']
        
        logger.info("Executing control flow for task """ + task.name + """")
        
        # Get previous task results for decision making
        previous_task_id = context.get('params', {}).get('previous_task_id')
        
        if previous_task_id:
            previous_result = task_instance.xcom_pull(task_ids=previous_task_id)
            logger.info(f"Previous task result: {previous_result}")
            
            # Control flow logic based on BTEQ condition
            condition_met = False
            
            # Example: Check error code or activity count
            if isinstance(previous_result, dict):
                error_code = previous_result.get('error_code', 0)
                activity_count = previous_result.get('activity_count', 0)
                
                # Implement condition from original BTEQ .IF statement
                condition_met = error_code == 0 and activity_count > 0
            
            logger.info(f"Condition evaluation result: {condition_met}")
            
            # Return branch task ID for BranchPythonOperator
            if condition_met:
                next_task = context.get('params', {}).get('success_task', 'success_path')
            else:
                next_task = context.get('params', {}).get('failure_task', 'failure_path')
            
            logger.info(f"Branching to task: {next_task}")
            return next_task
        
        return "default_path"
        
    except Exception as e:
        logger.error(f"Control flow execution failed: {str(e)}")
        raise

if __name__ == "__main__":
    # For testing purposes
    control_flow_logic()
"""
        
        return script_content
    
    def _generate_logging_script(self, task: ClassifiedTask) -> str:
        """Generate Python script for logging tasks"""
        
        script_content = self.template_imports + """

def logging_operation(**context):
    \"\"\"
    Logging operation converted from BTEQ logging commands
    Task: """ + task.name + """
    \"\"\"
    
    logger = logging.getLogger(__name__)
    
    try:
        # Get Airflow context
        execution_date = context['execution_date']
        task_instance = context['task_instance']
        dag_run = context['dag_run']
        
        logger.info("Executing logging operation for task """ + task.name + """")
        
        # Collect execution metadata
        log_data = {
            'task_id': task_instance.task_id,
            'dag_id': task_instance.dag_id,
            'execution_date': execution_date.isoformat(),
            'run_id': dag_run.run_id,
            'start_date': task_instance.start_date.isoformat() if task_instance.start_date else None,
            'state': task_instance.state,
            'hostname': task_instance.hostname,
            'operator': task_instance.operator
        }
        
        # Get previous task results for logging
        upstream_task_ids = context.get('params', {}).get('upstream_task_ids', [])
        
        for upstream_task_id in upstream_task_ids:
            try:
                upstream_result = task_instance.xcom_pull(task_ids=upstream_task_id)
                log_data[f'upstream_{upstream_task_id}_result'] = upstream_result
            except Exception as e:
                logger.warning(f"Could not retrieve result from {upstream_task_id}: {str(e)}")
        
        # Insert into audit table (connection should be configured in Airflow)
        conn_id = context.get('params', {}).get('conn_id', 'teradata_default')
        
        # Log to database
        engine = create_engine(f"postgresql://{conn_id}")
        
        # Define audit query (this will be executed at runtime in Airflow)
        audit_query = '''
        INSERT INTO etl_audit_log (
            task_id, dag_id, execution_date, run_id, 
            start_date, state, hostname, operator, 
            log_data, created_at
        ) VALUES (
            %(task_id)s, %(dag_id)s, %(execution_date)s, %(run_id)s,
            %(start_date)s, %(state)s, %(hostname)s, %(operator)s,
            %(log_data)s, NOW()
        )
        '''
        
        # Execute the audit logging
        with engine.connect() as conn:
            conn.execute(audit_query, {
                **log_data,
                'log_data': str(log_data)  # Store as JSON string
            })
        
        logger.info("Successfully logged audit information for task """ + task.name + """")
        
        return {"status": "success", "logged_data": log_data}
        
    except Exception as e:
        logger.error(f"Logging operation failed: {str(e)}")
        raise

if __name__ == "__main__":
    # For testing purposes
    logging_operation()
"""
        
        return script_content
    
    def _generate_generic_script(self, task: ClassifiedTask) -> str:
        """Generate generic Python script for other task types"""
        
        script_content = self.template_imports + """

def execute_task(**context):
    \"\"\"
    Generic task execution converted from BTEQ
    Task: """ + task.name + """
    Task Type: """ + task.task_type.value + """
    \"\"\"
    
    logger = logging.getLogger(__name__)
    
    try:
        # Get Airflow context
        execution_date = context['execution_date']
        task_instance = context['task_instance']
        
        logger.info("Executing task """ + task.name + """")
        logger.info("Task type: """ + task.task_type.value + """")
        
        # Task-specific logic would go here
        # This is a placeholder for tasks that don't fit other categories
        
        # Get parameters from Airflow params
        params = context.get('params', {})
        
        logger.info(f"Task parameters: {params}")
        
        # Execute the main logic
        result = {
            "status": "success",
            "execution_date": execution_date.isoformat(),
            "task_type": \"""" + task.task_type.value + """\",
            "message": "Task """ + task.name + """ completed successfully"
        }
        
        logger.info("Task """ + task.name + """ completed successfully")
        
        return result
        
    except Exception as e:
        logger.error(f"Task execution failed: {str(e)}")
        raise

if __name__ == "__main__":
    # For testing purposes
    execute_task()
"""
        
        return script_content
    
    def _generate_python_filename(self, task: ClassifiedTask) -> str:
        """Generate appropriate filename for Python script"""
        base_name = sanitize_filename(task.name)
        return f"{base_name}.py"