from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
from core.models import ClassifiedTask, GeneratedScript, AirflowDAG, AirflowTask, TaskType
from core.constants import AIRFLOW_OPERATORS
from core.exceptions import GenerationException
from utils.logger import bteq_logger
from utils.helpers import create_task_id, validate_dag_id, sanitize_filename
import re

class DAGBuilderAgent:
    """Agent responsible for building Airflow DAGs from classified tasks and generated scripts"""
    
    def __init__(self):
        self.default_args = {
            'owner': 'bteq-translator',
            'depends_on_past': False,
            'start_date': datetime(2024, 1, 1),
            'email_on_failure': True,
            'email_on_retry': False,
            'retries': 3,
            'retry_delay': timedelta(minutes=5),
            'execution_timeout': timedelta(hours=2)
        }
    
    async def build_dag(self, script_name: str, classified_tasks: List[ClassifiedTask], 
                       generated_scripts: List[GeneratedScript], 
                       options: Dict[str, Any], request_id: str) -> AirflowDAG:
        """Build complete Airflow DAG from classified tasks and generated scripts"""
        
        bteq_logger.info("DAGBuilderAgent", "dag_building_start", 
                        f"Building DAG for {len(classified_tasks)} tasks", 
                        {"task_count": len(classified_tasks), "script_count": len(generated_scripts)}, 
                        request_id)
        
        try:
            # Generate DAG ID and validate
            dag_id = self._generate_dag_id(script_name, options)
            if not validate_dag_id(dag_id):
                raise GenerationException(f"Invalid DAG ID generated: {dag_id}")
            
            # Analyze task dependencies
            dependency_graph = self._analyze_dependencies(classified_tasks, request_id)
            
            # Create Airflow tasks
            airflow_tasks = await self._create_airflow_tasks(
                classified_tasks, generated_scripts, dependency_graph, request_id
            )
            
            # Build DAG structure
            dag = AirflowDAG(
                dag_id=dag_id,
                description=self._generate_dag_description(script_name, classified_tasks),
                schedule_interval=options.get('schedule_interval'),
                start_date=options.get('start_date', '2024-01-01'),
                tasks=airflow_tasks,
                default_args=self._merge_default_args(options.get('default_args', {})),
                tags=self._generate_dag_tags(classified_tasks, options)
            )
            
            # Validate DAG structure
            await self._validate_dag_structure(dag, request_id)
            
            bteq_logger.info("DAGBuilderAgent", "dag_building_complete", 
                           f"Successfully built DAG {dag_id} with {len(airflow_tasks)} tasks", 
                           {"dag_id": dag_id, "task_count": len(airflow_tasks)}, 
                           request_id)
            
            return dag
            
        except Exception as e:
            bteq_logger.error("DAGBuilderAgent", "dag_building_error", 
                            f"DAG building failed: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise GenerationException(f"DAG building failed: {str(e)}")
    
    def _generate_dag_id(self, script_name: str, options: Dict[str, Any]) -> str:
        """Generate a valid Airflow DAG ID"""
        
        base_name = sanitize_filename(script_name).lower()
        base_name = re.sub(r'[^a-zA-Z0-9_]', '_', base_name)
        base_name = re.sub(r'_+', '_', base_name).strip('_')
        
        # Add prefix if provided
        prefix = options.get('dag_prefix', 'bteq_converted')
        
        # Add timestamp suffix for uniqueness
        timestamp = datetime.now().strftime('%Y%m%d')
        
        dag_id = f"{prefix}_{base_name}_{timestamp}"
        
        # Ensure length limit
        if len(dag_id) > 200:
            dag_id = dag_id[:200]
        
        return dag_id
    
    def _analyze_dependencies(self, tasks: List[ClassifiedTask], request_id: str) -> Dict[str, List[str]]:
        """Analyze task dependencies and create dependency graph"""
        
        bteq_logger.debug("DAGBuilderAgent", "dependency_analysis_start", 
                         "Analyzing task dependencies", 
                         {"task_count": len(tasks)}, request_id)
        
        dependency_graph = {}
        task_id_to_name = {}  # Map task IDs to task names for proper referencing
        
        # Initialize graph and create ID to name mapping
        for i, task in enumerate(tasks):
            task_name = create_task_id(task.name, i)  # Generate consistent task name
            dependency_graph[task.id] = []
            task_id_to_name[task.id] = task_name
        
        # Analyze dependencies based on different criteria
        for i, task in enumerate(tasks):
            # Sequential dependency (default for BTEQ scripts)
            if i > 0:
                previous_task = tasks[i - 1]
                dependency_graph[task.id].append(previous_task.id)
            
            # Control flow dependencies
            if task.task_type == TaskType.CONTROL_FLOW:
                dependency_graph = self._analyze_control_flow_dependencies(
                    task, tasks, dependency_graph, request_id
                )
            
            # Data dependencies
            dependency_graph = self._analyze_data_dependencies(
                task, tasks, dependency_graph, request_id
            )
        
        # Convert task IDs to task names in dependencies
        name_dependency_graph = {}
        for task_id, deps in dependency_graph.items():
            task_name = task_id_to_name[task_id]
            name_dependency_graph[task_name] = [
                task_id_to_name[dep_id] for dep_id in deps 
                if dep_id in task_id_to_name
            ]
        
        bteq_logger.debug("DAGBuilderAgent", "dependency_analysis_complete", 
                         "Completed dependency analysis", 
                         {"total_dependencies": sum(len(deps) for deps in name_dependency_graph.values())}, 
                         request_id)
        
        return name_dependency_graph
    
    def _analyze_control_flow_dependencies(self, task: ClassifiedTask, all_tasks: List[ClassifiedTask], 
                                         dependency_graph: Dict[str, List[str]], request_id: str) -> Dict[str, List[str]]:
        """Analyze control flow specific dependencies"""
        
        original_content = task.original_block.content.lower()
        
        # Handle .GOTO dependencies
        if '.goto' in original_content:
            goto_match = re.search(r'\.goto\s+(\w+)', original_content)
            if goto_match:
                target_label = goto_match.group(1)
                
                # Find the target label task
                for target_task in all_tasks:
                    if ('.label' in target_task.original_block.content.lower() and 
                        target_label in target_task.original_block.content.lower()):
                        # Create dependency to the label task
                        if target_task.id not in dependency_graph[task.id]:
                            dependency_graph[task.id].append(target_task.id)
                        break
        
        # Handle .IF dependencies - the IF task depends on previous tasks for condition evaluation
        if '.if' in original_content:
            # IF tasks typically depend on the immediate previous task for condition checking
            pass  # Already handled by sequential dependency
        
        return dependency_graph
    
    def _analyze_data_dependencies(self, task: ClassifiedTask, all_tasks: List[ClassifiedTask], 
                                 dependency_graph: Dict[str, List[str]], request_id: str) -> Dict[str, List[str]]:
        """Analyze data flow dependencies between tasks"""
        
        # Extract tables/views this task reads from
        task_dependencies = set(task.dependencies)
        
        # Find tasks that create these dependencies
        for dep_table in task_dependencies:
            for other_task in all_tasks:
                if other_task.id == task.id:
                    continue
                
                other_content = other_task.original_block.content.lower()
                
                # Check if other task creates/modifies this table
                if (any(keyword in other_content for keyword in ['create table', 'insert into', 'merge into']) and 
                    dep_table.lower() in other_content):
                    
                    if other_task.id not in dependency_graph[task.id]:
                        dependency_graph[task.id].append(other_task.id)
        
        return dependency_graph
    
    async def _create_airflow_tasks(self, classified_tasks: List[ClassifiedTask], 
                                  generated_scripts: List[GeneratedScript], 
                                  dependency_graph: Dict[str, List[str]], 
                                  request_id: str) -> List[AirflowTask]:
        """Create Airflow tasks from classified tasks and generated scripts"""
        
        bteq_logger.debug("DAGBuilderAgent", "airflow_task_creation_start", 
                         "Creating Airflow tasks", 
                         {"classified_task_count": len(classified_tasks)}, request_id)
        
        airflow_tasks = []
        
        # Create script lookup
        script_lookup = {script.task_id: script for script in generated_scripts}
        
        for i, task in enumerate(classified_tasks):
            try:
                airflow_task = await self._create_single_airflow_task(
                    task, script_lookup.get(task.id), dependency_graph.get(task.id, []), 
                    i, request_id
                )
                airflow_tasks.append(airflow_task)
                
            except Exception as e:
                bteq_logger.warning("DAGBuilderAgent", "task_creation_failed", 
                                  f"Failed to create Airflow task for {task.name}: {str(e)}", 
                                  {"task_id": task.id, "error": str(e)}, request_id)
                # Create a dummy task as fallback
                fallback_task = self._create_dummy_task(task, i)
                airflow_tasks.append(fallback_task)
        
        bteq_logger.debug("DAGBuilderAgent", "airflow_task_creation_complete", 
                         f"Created {len(airflow_tasks)} Airflow tasks", 
                         {"task_count": len(airflow_tasks)}, request_id)
        
        return airflow_tasks
    
    async def _create_single_airflow_task(self, task: ClassifiedTask, script: Optional[GeneratedScript], 
                                        dependencies: List[str], index: int, request_id: str) -> AirflowTask:
        """Create a single Airflow task"""
        
        # Generate task ID
        task_id = create_task_id(task.name, index)
        
        # Determine operator type and parameters
        operator_type, parameters = self._determine_operator_and_params(task, script, request_id)
        
        # Set up dependencies (will be handled in DAG generation)
        airflow_task = AirflowTask(
            task_id=task_id,
            operator_type=operator_type,
            parameters=parameters,
            dependencies=dependencies,
            retries=task.parameters.get('retries', 3),
            retry_delay=task.parameters.get('retry_delay', 300),
            timeout=task.parameters.get('timeout', 3600)
        )
        
        bteq_logger.debug("DAGBuilderAgent", "airflow_task_created", 
                         f"Created {operator_type} task: {task_id}", 
                         {"task_id": task_id, "operator": operator_type, "dependency_count": len(dependencies)}, 
                         request_id)
        
        return airflow_task
    
    def _determine_operator_and_params(self, task: ClassifiedTask, script: Optional[GeneratedScript], 
                                     request_id: str) -> tuple[str, Dict[str, Any]]:
        """Determine the appropriate Airflow operator and parameters"""
        
        base_params = {
            'task_id': '{{ task.task_id }}',
            'dag': '{{ dag }}',
        }
        
        if task.task_type == TaskType.SQL:
            operator_type = "PostgresOperator"
            if script and script.script_type == "sql":
                base_params.update({
                    'sql': script.filename,
                    'postgres_conn_id': task.parameters.get('conn_id', 'postgres_default'),
                    'autocommit': task.parameters.get('autocommit', True),
                    'parameters': task.parameters.get('sql_parameters', {})
                })
            else:
                # Fallback to inline SQL
                sql_statements = task.original_block.sql_statements
                base_params.update({
                    'sql': sql_statements[0] if sql_statements else 'SELECT 1;',
                    'postgres_conn_id': task.parameters.get('conn_id', 'postgres_default')
                })
        
        elif task.task_type == TaskType.DATA_MOVEMENT:
            operator_type = "PythonOperator"
            if script and script.script_type == "python":
                base_params.update({
                    'python_callable': 'execute_data_movement',
                    'op_kwargs': {
                        'script_path': script.filename,
                        'task_params': task.parameters
                    }
                })
            else:
                base_params.update({
                    'python_callable': 'generic_data_movement',
                    'op_kwargs': task.parameters
                })
        
        elif task.task_type == TaskType.CONTROL_FLOW:
            operator_type = "BranchPythonOperator"
            if script and script.script_type == "python":
                base_params.update({
                    'python_callable': 'control_flow_logic',
                    'op_kwargs': {
                        'script_path': script.filename,
                        'condition': task.parameters.get('condition', ''),
                        'condition_type': task.parameters.get('condition_type', 'default')
                    }
                })
            else:
                base_params.update({
                    'python_callable': 'generic_branch_logic',
                    'op_kwargs': task.parameters
                })
        
        elif task.task_type == TaskType.SHELL:
            operator_type = "BashOperator"
            if script and script.script_type == "shell":
                base_params.update({
                    'bash_command': f'bash {script.filename}',
                    'env': {
                        'AIRFLOW_CTX_DAG_ID': '{{ dag.dag_id }}',
                        'AIRFLOW_CTX_TASK_ID': '{{ task.task_id }}',
                        'AIRFLOW_CTX_EXECUTION_DATE': '{{ ds }}'
                    }
                })
            else:
                # Extract command from original content
                command = self._extract_shell_command(task.original_block.content)
                base_params.update({
                    'bash_command': command,
                    'env': {
                        'AIRFLOW_CTX_DAG_ID': '{{ dag.dag_id }}',
                        'AIRFLOW_CTX_TASK_ID': '{{ task.task_id }}',
                        'AIRFLOW_CTX_EXECUTION_DATE': '{{ ds }}'
                    }
                })
        
        elif task.task_type == TaskType.LOGGING:
            operator_type = "PythonOperator"
            base_params.update({
                'python_callable': 'logging_operation',
                'op_kwargs': {
                    'script_path': script.filename if script else None,
                    'log_params': task.parameters
                }
            })
        
        else:
            # Default to PythonOperator
            operator_type = "PythonOperator"
            base_params.update({
                'python_callable': 'generic_task_execution',
                'op_kwargs': {
                    'script_path': script.filename if script else None,
                    'task_params': task.parameters,
                    'original_content': task.original_block.content
                }
            })
        
        return operator_type, base_params
    
    def _extract_shell_command(self, content: str) -> str:
        """Extract shell command from BTEQ content"""
        
        # Look for .OS commands
        os_match = re.search(r'\.OS\s+(.+)', content, re.IGNORECASE)
        if os_match:
            return os_match.group(1).strip()
        
        # Look for .RUN FILE commands
        run_file_match = re.search(r'\.RUN\s+FILE\s*=\s*["\']?([^"\';\s]+)["\']?', content, re.IGNORECASE)
        if run_file_match:
            file_path = run_file_match.group(1)
            return f'bash {file_path}'
        
        # Default command
        return 'echo "No specific command found"'
    
    def _create_dummy_task(self, task: ClassifiedTask, index: int) -> AirflowTask:
        """Create a dummy task as fallback"""
        
        task_id = create_task_id(f"dummy_{task.name}", index)
        
        return AirflowTask(
            task_id=task_id,
            operator_type="DummyOperator",
            parameters={
                'task_id': task_id,
                'dag': '{{ dag }}'
            },
            dependencies=[],
            retries=0,
            retry_delay=300,
            timeout=300
        )
    
    def _generate_dag_description(self, script_name: str, tasks: List[ClassifiedTask]) -> str:
        """Generate DAG description"""
        
        task_summary = {}
        for task in tasks:
            task_type = task.task_type.value
            task_summary[task_type] = task_summary.get(task_type, 0) + 1
        
        summary_parts = [f"{count} {task_type}" for task_type, count in task_summary.items()]
        
        return f"""
Converted BTEQ script: {script_name}
Generated by BTEQ-to-Airflow Translator

Task Summary: {', '.join(summary_parts)}
Total Tasks: {len(tasks)}

This DAG was automatically generated from a Teradata BTEQ script.
Please review all tasks and configurations before deployment.
        """.strip()
    
    def _merge_default_args(self, custom_args: Dict[str, Any]) -> Dict[str, Any]:
        """Merge custom arguments with default arguments"""
        
        merged_args = self.default_args.copy()
        merged_args.update(custom_args)
        
        # Convert datetime objects to strings for JSON serialization
        for key, value in merged_args.items():
            if isinstance(value, datetime):
                merged_args[key] = value.isoformat()
            elif isinstance(value, timedelta):
                merged_args[key] = int(value.total_seconds())
        
        return merged_args
    
    def _generate_dag_tags(self, tasks: List[ClassifiedTask], options: Dict[str, Any]) -> List[str]:
        """Generate DAG tags"""
        
        tags = ['bteq-converted', 'auto-generated']
        
        # Add tags based on task types
        task_types = {task.task_type.value for task in tasks}
        tags.extend(f'has-{task_type}' for task_type in task_types)
        
        # Add custom tags
        custom_tags = options.get('tags', [])
        tags.extend(custom_tags)
        
        # Add complexity tag
        complexity = self._assess_dag_complexity(tasks)
        tags.append(f'complexity-{complexity}')
        
        return list(set(tags))  # Remove duplicates
    
    def _assess_dag_complexity(self, tasks: List[ClassifiedTask]) -> str:
        """Assess the complexity of the DAG"""
        
        task_count = len(tasks)
        control_flow_count = sum(1 for task in tasks if task.task_type == TaskType.CONTROL_FLOW)
        avg_confidence = sum(task.confidence_score for task in tasks) / len(tasks) if tasks else 0
        
        if task_count > 20 or control_flow_count > 5 or avg_confidence < 0.6:
            return 'high'
        elif task_count > 10 or control_flow_count > 2 or avg_confidence < 0.8:
            return 'medium'
        else:
            return 'low'
    
    async def _validate_dag_structure(self, dag: AirflowDAG, request_id: str) -> None:
        """Validate the generated DAG structure"""
        
        bteq_logger.debug("DAGBuilderAgent", "dag_validation_start", 
                         "Validating DAG structure", 
                         {"dag_id": dag.dag_id}, request_id)
        
        # Validate DAG ID
        if not validate_dag_id(dag.dag_id):
            raise GenerationException(f"Invalid DAG ID: {dag.dag_id}")
        
        # Validate tasks
        if not dag.tasks:
            raise GenerationException("DAG has no tasks")
        
        # Check for duplicate task IDs
        task_ids = [task.task_id for task in dag.tasks]
        if len(task_ids) != len(set(task_ids)):
            duplicates = [tid for tid in task_ids if task_ids.count(tid) > 1]
            raise GenerationException(f"Duplicate task IDs found: {duplicates}")
        
        # Validate task dependencies
        all_task_ids = set(task_ids)
        for task in dag.tasks:
            for dep_id in task.dependencies:
                if dep_id not in all_task_ids:
                    bteq_logger.warning("DAGBuilderAgent", "invalid_dependency", 
                                      f"Task {task.task_id} depends on non-existent task {dep_id}", 
                                      {"task_id": task.task_id, "invalid_dep": dep_id}, request_id)
        
        # Check for circular dependencies (basic check)
        self._check_circular_dependencies(dag.tasks, request_id)
        
        bteq_logger.debug("DAGBuilderAgent", "dag_validation_complete", 
                         "DAG structure validation passed", 
                         {"dag_id": dag.dag_id, "task_count": len(dag.tasks)}, request_id)
    
    def _check_circular_dependencies(self, tasks: List[AirflowTask], request_id: str) -> None:
        """Check for circular dependencies in the task graph"""
        
        # Build adjacency list
        graph = {}
        for task in tasks:
            graph[task.task_id] = task.dependencies
        
        # DFS to detect cycles
        visited = set()
        rec_stack = set()
        
        def dfs(node):
            if node in rec_stack:
                return True  # Cycle detected
            if node in visited:
                return False
            
            visited.add(node)
            rec_stack.add(node)
            
            for neighbor in graph.get(node, []):
                if neighbor in graph and dfs(neighbor):
                    return True
            
            rec_stack.remove(node)
            return False
        
        for task_id in graph:
            if task_id not in visited:
                if dfs(task_id):
                    bteq_logger.warning("DAGBuilderAgent", "circular_dependency_detected", 
                                      "Circular dependency detected in task graph", 
                                      {"starting_task": task_id}, request_id)
                    # Don't raise exception, just warn - Airflow will catch this
    
    async def generate_dag_file(self, dag: AirflowDAG, scripts: List[GeneratedScript], 
                              request_id: str) -> str:
        """Generate the actual Python DAG file content"""
        
        bteq_logger.info("DAGBuilderAgent", "dag_file_generation_start", 
                        f"Generating DAG file for {dag.dag_id}", 
                        {"dag_id": dag.dag_id, "task_count": len(dag.tasks)}, request_id)
        
        try:
            dag_content = self._build_dag_file_content(dag, scripts)
            
            bteq_logger.info("DAGBuilderAgent", "dag_file_generation_complete", 
                           f"Generated DAG file content ({len(dag_content)} characters)", 
                           {"dag_id": dag.dag_id, "content_length": len(dag_content)}, request_id)
            
            return dag_content
            
        except Exception as e:
            bteq_logger.error("DAGBuilderAgent", "dag_file_generation_error", 
                            f"DAG file generation failed: {str(e)}", 
                            {"dag_id": dag.dag_id, "error": str(e)}, request_id)
            raise GenerationException(f"DAG file generation failed: {str(e)}")
    
    def _build_dag_file_content(self, dag: AirflowDAG, scripts: List[GeneratedScript]) -> str:
        """Build the complete DAG file content"""
        
        # Generate imports
        imports = self._generate_imports(dag.tasks)
        
        # Generate default args
        default_args_str = self._generate_default_args_string(dag.default_args)
        
        # Generate task definitions
        task_definitions = self._generate_task_definitions(dag.tasks, scripts)
        
        # Generate dependencies
        dependencies_str = self._generate_dependencies_string(dag.tasks)
        
        # Build complete DAG file
        dag_file = f'''"""
{dag.description}
"""
from datetime import datetime, timedelta
{imports}

# Default arguments
default_args = {default_args_str}

# DAG definition
dag = DAG(
    '{dag.dag_id}',
    default_args=default_args,
    description='{dag.description.replace(chr(10), " ")}',
    schedule_interval={repr(dag.schedule_interval)},
    start_date=datetime.fromisoformat('{dag.start_date}'),
    catchup=False,
    tags={dag.tags}
)

{task_definitions}

# Task dependencies
{dependencies_str}
'''
        
        return dag_file
    
    def _generate_imports(self, tasks: List[AirflowTask]) -> str:
        """Generate necessary imports based on task operators"""
        
        imports = set([
            "from airflow import DAG",
            "from airflow.operators.dummy import DummyOperator"
        ])
        
        operator_imports = {
            "PostgresOperator": "from airflow.providers.postgres.operators.postgres import PostgresOperator",
            "PythonOperator": "from airflow.operators.python import PythonOperator",
            "BashOperator": "from airflow.operators.bash import BashOperator",
            "BranchPythonOperator": "from airflow.operators.python import BranchPythonOperator",
            "DummyOperator": "from airflow.operators.dummy import DummyOperator"
        }
        
        for task in tasks:
            if task.operator_type in operator_imports:
                imports.add(operator_imports[task.operator_type])
        
        return '\n'.join(sorted(imports))
    
    def _generate_default_args_string(self, default_args: Dict[str, Any]) -> str:
        """Generate default_args dictionary string"""
        
        args_lines = []
        for key, value in default_args.items():
            if isinstance(value, str):
                if key.endswith('_date') and 'T' in value:
                    # Parse ISO datetime
                    args_lines.append(f"    '{key}': datetime.fromisoformat('{value}'),")
                else:
                    args_lines.append(f"    '{key}': '{value}',")
            elif isinstance(value, bool):
                args_lines.append(f"    '{key}': {str(value)},")
            elif isinstance(value, int):
                if key.endswith('_delay'):
                    args_lines.append(f"    '{key}': timedelta(seconds={value}),")
                else:
                    args_lines.append(f"    '{key}': {value},")
            else:
                args_lines.append(f"    '{key}': {repr(value)},")
        
        return "{\n" + '\n'.join(args_lines) + "\n}"
    
    def _generate_task_definitions(self, tasks: List[AirflowTask], scripts: List[GeneratedScript]) -> str:
        """Generate task definition strings"""
        
        task_defs = []
        
        for task in tasks:
            # Generate parameters string
            params_lines = []
            for key, value in task.parameters.items():
                if key in ['task_id', 'dag']:
                    continue  # These are handled separately
                
                if isinstance(value, str):
                    params_lines.append(f"    {key}={repr(value)},")
                else:
                    params_lines.append(f"    {key}={repr(value)},")
            
            params_str = '\n'.join(params_lines)
            
            # Generate task definition
            task_def = f"""
{task.task_id} = {task.operator_type}(
    task_id='{task.task_id}',
    dag=dag,
{params_str}
    retries={task.retries},
    retry_delay=timedelta(seconds={task.retry_delay}),
    execution_timeout=timedelta(seconds={task.timeout})
)"""
            
            task_defs.append(task_def)
        
        return '\n'.join(task_defs)
    
    def _generate_dependencies_string(self, tasks: List[AirflowTask]) -> str:
        """Generate task dependencies string"""
        
        dependency_lines = []
        
        for task in tasks:
            if task.dependencies:
                deps_str = ' >> '.join([f'{dep_id}' for dep_id in task.dependencies])
                dependency_lines.append(f"{deps_str} >> {task.task_id}")
        
        return '\n'.join(dependency_lines) if dependency_lines else "# No explicit dependencies defined"