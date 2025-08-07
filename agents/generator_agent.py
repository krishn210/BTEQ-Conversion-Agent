from typing import List
from core.models import ClassifiedTask, GeneratedScript, TaskType
from generators.sql_generator import SQLGenerator
from generators.python_generator import PythonGenerator
from generators.shell_generator import ShellGenerator
from utils.logger import bteq_logger

class GeneratorAgent:
    """Agent responsible for generating scripts from classified tasks"""
    
    def __init__(self):
        self.sql_generator = SQLGenerator()
        self.python_generator = PythonGenerator()
        self.shell_generator = ShellGenerator()
    
    async def generate_scripts(self, tasks: List[ClassifiedTask], request_id: str) -> List[GeneratedScript]:
        """Generate scripts for all classified tasks"""
        
        bteq_logger.info("GeneratorAgent", "generation_start", 
                        f"Starting script generation for {len(tasks)} tasks", 
                        {"task_count": len(tasks)}, request_id)
        
        generated_scripts = []
        
        for i, task in enumerate(tasks):
            try:
                bteq_logger.debug("GeneratorAgent", "generating_task_script", 
                                f"Generating script for task {i+1}/{len(tasks)}: {task.name}", 
                                {"task_id": task.id, "task_type": task.task_type.value}, request_id)
                
                scripts = await self._generate_task_scripts(task, request_id)
                generated_scripts.extend(scripts)
                
            except Exception as e:
                bteq_logger.warning("GeneratorAgent", "task_generation_failed", 
                                  f"Failed to generate script for task {task.name}: {str(e)}", 
                                  {"task_id": task.id, "error": str(e)}, request_id)
                # Continue with other tasks
        
        bteq_logger.info("GeneratorAgent", "generation_complete", 
                        f"Generated {len(generated_scripts)} scripts", 
                        {"script_count": len(generated_scripts)}, request_id)
        
        return generated_scripts
    
    async def _generate_task_scripts(self, task: ClassifiedTask, request_id: str) -> List[GeneratedScript]:
        """Generate scripts for a single task"""
        
        scripts = []
        
        if task.task_type == TaskType.SQL:
            sql_script = await self.sql_generator.generate_sql_script(task, request_id)
            scripts.append(sql_script)
        
        elif task.task_type in [TaskType.DATA_MOVEMENT, TaskType.CONTROL_FLOW, TaskType.LOGGING]:
            python_script = await self.python_generator.generate_python_script(task, request_id)
            scripts.append(python_script)
        
        elif task.task_type == TaskType.SHELL:
            shell_script = await self.shell_generator.generate_shell_script(task, request_id)
            scripts.append(shell_script)
            
            # Also generate a Python wrapper for better Airflow integration
            python_script = await self.python_generator.generate_python_script(task, request_id)
            scripts.append(python_script)
        
        else:
            # Default to Python script
            python_script = await self.python_generator.generate_python_script(task, request_id)
            scripts.append(python_script)
        
        return scripts