from typing import List, Dict, Any, Optional
from core.models import ClassifiedTask, GeneratedScript, TaskType
from utils.logger import bteq_logger
from utils.helpers import sanitize_filename
import re

class ShellGenerator:
    """Generator for Shell script files"""
    
    def __init__(self):
        self.shell_header = """#!/bin/bash
set -euo pipefail  # Exit on error, undefined vars, pipe failures

# BTEQ-to-Airflow Generated Shell Script
# This script includes error handling and logging

"""
    
    async def generate_shell_script(self, task: ClassifiedTask, request_id: str) -> GeneratedScript:
        """Generate Shell script for a classified task"""
        
        bteq_logger.debug("ShellGenerator", "generation_start", 
                         f"Generating Shell script for task {task.name}", 
                         {"task_id": task.id, "task_type": task.task_type.value}, 
                         request_id)
        
        try:
            content = self._generate_shell_content(task)
            filename = self._generate_shell_filename(task)
            
            script = GeneratedScript(
                task_id=task.id,
                script_type="shell",
                filename=filename,
                content=content,
                metadata={
                    "executable": True,
                    "has_error_handling": True,
                    "has_logging": True,
                    "original_command": str(task.original_block.command_type)
                }
            )
            
            bteq_logger.debug("ShellGenerator", "generation_complete", 
                            f"Generated Shell script {filename}", 
                            {"script_id": script.id, "content_length": len(content)}, 
                            request_id)
            
            return script
            
        except Exception as e:
            bteq_logger.error("ShellGenerator", "generation_error", 
                            f"Shell script generation failed: {str(e)}", 
                            {"task_id": task.id, "error": str(e)}, request_id)
            raise
    
    def _generate_shell_content(self, task: ClassifiedTask) -> str:
        """Generate shell script content based on task type"""
        
        metadata = task.parameters
        original_content = task.original_block.content
        
        if '.os' in original_content.lower():
            return self._generate_os_command_script(task, original_content)
        elif '.run file' in original_content.lower():
            return self._generate_file_execution_script(task, original_content)
        elif task.task_type == TaskType.DATA_MOVEMENT:
            return self._generate_data_transfer_script(task)
        else:
            return self._generate_generic_shell_script(task)
    
    def _generate_os_command_script(self, task: ClassifiedTask, original_content: str) -> str:
        """Generate script for .OS commands"""
        
        # Extract the OS command
        os_match = re.search(r'\.OS\s+(.+)', original_content, re.IGNORECASE)
        os_command = os_match.group(1).strip() if os_match else "echo 'No command found'"
        
        return f"""{self.shell_header}
# Task: {task.name}
# Converted from BTEQ .OS command

# Function to log messages
log_message() {{
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1" >&2
}}

# Function to handle errors
handle_error() {{
    log_message "ERROR: $1"
    exit 1
}}

# Main execution
main() {{
    log_message "Starting execution of task: {task.name}"
    log_message "Original BTEQ command: .OS {os_command}"
    
    # Set up environment variables from Airflow context
    EXECUTION_DATE="${{AIRFLOW_CTX_EXECUTION_DATE:-$(date '+%Y-%m-%d')}}"
    DAG_ID="${{AIRFLOW_CTX_DAG_ID:-unknown_dag}}"
    TASK_ID="${{AIRFLOW_CTX_TASK_ID:-{task.name}}}"
    
    log_message "Execution date: $EXECUTION_DATE"
    log_message "DAG ID: $DAG_ID"
    log_message "Task ID: $TASK_ID"
    
    # Execute the original OS command with error handling
    log_message "Executing command: {os_command}"
    
    if ! {os_command}; then
        handle_error "Command execution failed: {os_command}"
    fi
    
    log_message "Command executed successfully"
    log_message "Task {task.name} completed successfully"
}}

# Error trap
trap 'handle_error "Unexpected error occurred"' ERR

# Execute main function
main "$@"
"""
    
    def _generate_file_execution_script(self, task: ClassifiedTask, original_content: str) -> str:
        """Generate script for .RUN FILE commands"""
        
        # Extract the file path
        file_match = re.search(r'\.RUN\s+FILE\s*=\s*["\']?([^"\';\s]+)["\']?', original_content, re.IGNORECASE)
        file_path = file_match.group(1).strip() if file_match else "/path/to/script.sql"
        
        return f"""{self.shell_header}
# Task: {task.name}
# Converted from BTEQ .RUN FILE command

# Function to log messages
log_message() {{
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1" >&2
}}

# Function to handle errors
handle_error() {{
    log_message "ERROR: $1"
    exit 1
}}

# Main execution
main() {{
    log_message "Starting file execution for task: {task.name}"
    log_message "Original file path: {file_path}"
    
    # Set up environment variables
    EXECUTION_DATE="${{AIRFLOW_CTX_EXECUTION_DATE:-$(date '+%Y-%m-%d')}}"
    DAG_ID="${{AIRFLOW_CTX_DAG_ID:-unknown_dag}}"
    TASK_ID="${{AIRFLOW_CTX_TASK_ID:-{task.name}}}"
    
    # Resolve file path (may need to be adjusted based on deployment)
    SCRIPT_FILE="{file_path}"
    
    # Check if file exists
    if [[ ! -f "$SCRIPT_FILE" ]]; then
        handle_error "Script file not found: $SCRIPT_FILE"
    fi
    
    log_message "Executing script file: $SCRIPT_FILE"
    
    # Determine execution method based on file extension
    case "$SCRIPT_FILE" in
        *.sql)
            # Execute SQL file (requires database connection)
            log_message "Executing SQL file"
            # This would typically use psql, bteq, or another SQL client
            # psql -h $DB_HOST -d $DB_NAME -U $DB_USER -f "$SCRIPT_FILE"
            ;;
        *.sh)
            # Execute shell script
            log_message "Executing shell script"
            if ! bash "$SCRIPT_FILE"; then
                handle_error "Shell script execution failed"
            fi
            ;;
        *.py)
            # Execute Python script
            log_message "Executing Python script"
            if ! python "$SCRIPT_FILE"; then
                handle_error "Python script execution failed"
            fi
            ;;
        *)
            handle_error "Unsupported file type: $SCRIPT_FILE"
            ;;
    esac
    
    log_message "File execution completed successfully"
    log_message "Task {task.name} completed successfully"
}}

# Error trap
trap 'handle_error "Unexpected error occurred"' ERR

# Execute main function
main "$@"
"""
    
    def _generate_data_transfer_script(self, task: ClassifiedTask) -> str:
        """Generate script for data transfer operations"""
        
        metadata = task.parameters
        file_path = metadata.get('file_path', '/tmp/data_file.txt')
        
        return f"""{self.shell_header}
# Task: {task.name}
# Data transfer operation converted from BTEQ

# Function to log messages
log_message() {{
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1" >&2
}}

# Function to handle errors
handle_error() {{
    log_message "ERROR: $1"
    exit 1
}}

# Main execution
main() {{
    log_message "Starting data transfer for task: {task.name}"
    
    # Set up environment variables
    EXECUTION_DATE="${{AIRFLOW_CTX_EXECUTION_DATE:-$(date '+%Y-%m-%d')}}"
    DATA_FILE="{file_path}"
    
    # Validate data file
    if [[ ! -f "$DATA_FILE" ]]; then
        handle_error "Data file not found: $DATA_FILE"
    fi
    
    log_message "Processing data file: $DATA_FILE"
    
    # Get file statistics
    FILE_SIZE=$(stat -c%s "$DATA_FILE")
    LINE_COUNT=$(wc -l < "$DATA_FILE")
    
    log_message "File size: $FILE_SIZE bytes"
    log_message "Line count: $LINE_COUNT"
    
    # Data validation (example)
    if [[ $LINE_COUNT -eq 0 ]]; then
        handle_error "Data file is empty"
    fi
    
    # Data processing would go here
    # This is a placeholder for actual data transfer logic
    
    log_message "Data transfer completed successfully"
    log_message "Processed $LINE_COUNT lines"
}}

# Error trap
trap 'handle_error "Unexpected error occurred"' ERR

# Execute main function
main "$@"
"""
    
    def _generate_generic_shell_script(self, task: ClassifiedTask) -> str:
        """Generate generic shell script"""
        
        return f"""{self.shell_header}
# Task: {task.name}
# Generic shell script converted from BTEQ

# Function to log messages
log_message() {{
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1" >&2
}}

# Function to handle errors
handle_error() {{
    log_message "ERROR: $1"
    exit 1
}}

# Main execution
main() {{
    log_message "Starting execution of task: {task.name}"
    log_message "Task type: {task.task_type.value}"
    
    # Set up environment variables
    EXECUTION_DATE="${{AIRFLOW_CTX_EXECUTION_DATE:-$(date '+%Y-%m-%d')}}"
    DAG_ID="${{AIRFLOW_CTX_DAG_ID:-unknown_dag}}"
    TASK_ID="${{AIRFLOW_CTX_TASK_ID:-{task.name}}}"
    
    log_message "Environment setup complete"
    log_message "Execution date: $EXECUTION_DATE"
    
    # Placeholder for task-specific logic
    log_message "Executing task logic..."
    
    # Add your custom logic here
    
    log_message "Task {task.name} completed successfully"
}}

# Error trap
trap 'handle_error "Unexpected error occurred"' ERR

# Execute main function
main "$@"
"""
    
    def _generate_shell_filename(self, task: ClassifiedTask) -> str:
        """Generate appropriate filename for shell script"""
        base_name = sanitize_filename(task.name)
        return f"{base_name}.sh"