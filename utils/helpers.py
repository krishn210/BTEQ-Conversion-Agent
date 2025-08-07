import os
import re
import hashlib
from typing import List, Dict, Any, Optional
from datetime import datetime
import aiofiles

async def read_file_content(file_path: str) -> str:
    """Read file content asynchronously"""
    async with aiofiles.open(file_path, 'r', encoding='utf-8') as f:
        return await f.read()

async def write_file_content(file_path: str, content: str) -> None:
    """Write file content asynchronously"""
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    async with aiofiles.open(file_path, 'w', encoding='utf-8') as f:
        await f.write(content)

def generate_file_hash(content: str) -> str:
    """Generate MD5 hash of file content"""
    return hashlib.md5(content.encode()).hexdigest()

def sanitize_filename(filename: str) -> str:
    """Sanitize filename for safe file system operations"""
    # Remove invalid characters
    sanitized = re.sub(r'[<>:"/\\|?*]', '_', filename)
    # Remove leading/trailing spaces and dots
    sanitized = sanitized.strip(' .')
    # Limit length
    if len(sanitized) > 200:
        sanitized = sanitized[:200]
    return sanitized

def extract_sql_from_bteq(content: str) -> List[str]:
    """Extract SQL statements from BTEQ content"""
    sql_statements = []
    lines = content.split('\n')
    current_sql = []
    in_sql_block = False
    
    for line in lines:
        line = line.strip()
        
        # Skip empty lines and comments
        if not line or line.startswith('--'):
            continue
        
        # Check if line starts with BTEQ command
        if line.startswith('.'):
            if current_sql and in_sql_block:
                sql_statements.append('\n'.join(current_sql))
                current_sql = []
                in_sql_block = False
        else:
            # This is likely SQL
            in_sql_block = True
            current_sql.append(line)
    
    # Add final SQL block if exists
    if current_sql and in_sql_block:
        sql_statements.append('\n'.join(current_sql))
    
    return sql_statements

def create_task_id(base_name: str, index: int) -> str:
    """Create a valid Airflow task ID"""
    # Replace invalid characters with underscores
    task_id = re.sub(r'[^a-zA-Z0-9_]', '_', base_name.lower())
    # Remove consecutive underscores
    task_id = re.sub(r'_+', '_', task_id)
    # Remove leading/trailing underscores
    task_id = task_id.strip('_')
    # Add index
    return f"{task_id}_{index:03d}"

def validate_dag_id(dag_id: str) -> bool:
    """Validate Airflow DAG ID format"""
    pattern = r'^[a-zA-Z][a-zA-Z0-9_]*$'
    return bool(re.match(pattern, dag_id)) and len(dag_id) <= 250