import boto3
import json
from typing import Dict, Any, List, Optional
from config.settings import settings
from core.exceptions import BedrockException
from utils.logger import bteq_logger
import asyncio
from concurrent.futures import ThreadPoolExecutor

class BedrockService:
    """Service for AWS Bedrock AI operations"""
    
    def __init__(self):
        self.client = boto3.client(
            'bedrock-runtime',
            region_name=settings.AWS_REGION,
            aws_access_key_id=settings.AWS_ACCESS_KEY_ID,
            aws_secret_access_key=settings.AWS_SECRET_ACCESS_KEY
        )
        self.model_id = settings.BEDROCK_MODEL_ID
        self.inference_profile_arn = settings.BEDROCK_INFERENCE_PROFILE_ARN 
        self.executor = ThreadPoolExecutor(max_workers=4)
    
    async def analyze_bteq_semantics(self, parsed_blocks: List[Dict[str, Any]], 
                                   request_id: str) -> Dict[str, Any]:
        """Perform semantic analysis on parsed BTEQ blocks"""
        
        bteq_logger.info("BedrockService", "semantic_analysis_start", 
                        "Starting semantic analysis of BTEQ blocks", 
                        {"block_count": len(parsed_blocks)}, request_id)
        
        try:
            # Prepare prompt for semantic analysis
            prompt = self._create_semantic_analysis_prompt(parsed_blocks)
            
            # Call Bedrock
            response = await self._invoke_bedrock_async(prompt, request_id)
            
            # Parse response
            analysis_result = self._parse_semantic_response(response, request_id)
            
            bteq_logger.info("BedrockService", "semantic_analysis_complete", 
                           "Completed semantic analysis", 
                           {"analyzed_blocks": len(analysis_result.get("block_analysis", []))}, 
                           request_id)
            
            return analysis_result
            
        except Exception as e:
            bteq_logger.error("BedrockService", "semantic_analysis_error", 
                            f"Semantic analysis failed: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise BedrockException(f"Semantic analysis failed: {str(e)}")
    
    async def classify_task_intent(self, block_content: str, metadata: Dict[str, Any], 
                                 request_id: str) -> Dict[str, Any]:
        """Classify the intent of a BTEQ block"""
        
        bteq_logger.debug("BedrockService", "task_classification_start", 
                         "Starting task intent classification", 
                         {"metadata_keys": list(metadata.keys())}, request_id)
        
        try:
            prompt = self._create_classification_prompt(block_content, metadata)
            
            response = await self._invoke_bedrock_async(prompt, request_id)
            
            classification_result = self._parse_classification_response(response, request_id)
            
            bteq_logger.debug("BedrockService", "task_classification_complete", 
                            "Completed task classification", 
                            {"classified_type": classification_result.get("task_type")}, 
                            request_id)
            
            return classification_result
            
        except Exception as e:
            bteq_logger.error("BedrockService", "task_classification_error", 
                            f"Task classification failed: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise BedrockException(f"Task classification failed: {str(e)}")
    
    async def generate_script_suggestions(self, task_type: str, task_description: str, 
                                        original_content: str, request_id: str) -> Dict[str, Any]:
        """Generate script suggestions for a classified task"""
        
        bteq_logger.debug("BedrockService", "script_generation_start", 
                         "Starting script generation", 
                         {"task_type": task_type}, request_id)
        
        try:
            prompt = self._create_generation_prompt(task_type, task_description, original_content)
            
            response = await self._invoke_bedrock_async(prompt, request_id)
            
            generation_result = self._parse_generation_response(response, request_id)
            
            bteq_logger.debug("BedrockService", "script_generation_complete", 
                            "Completed script generation", 
                            {"generated_scripts": len(generation_result.get("scripts", []))}, 
                            request_id)
            
            return generation_result
            
        except Exception as e:
            bteq_logger.error("BedrockService", "script_generation_error", 
                            f"Script generation failed: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise BedrockException(f"Script generation failed: {str(e)}")
    
    async def _invoke_bedrock_async(self, prompt: str, request_id: str) -> str:
        """Invoke Bedrock model asynchronously"""
        
        def _invoke_bedrock_sync():
            body = {
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": 4000,
                "temperature": 0.1,
                "messages": [
                    {
                        "role": "user",
                        "content": prompt
                    }
                ]
            }
            
            response = self.client.invoke_model(
                modelId=self.model_id,
                contentType="application/json",
                accept="application/json",
                body=json.dumps(body)
            )
                        
            response_body = json.loads(response['body'].read())
            return response_body['content'][0]['text']
        
        try:
            loop = asyncio.get_event_loop()
            response = await loop.run_in_executor(self.executor, _invoke_bedrock_sync)
            
            bteq_logger.debug("BedrockService", "bedrock_invoke_success", 
                            "Successfully invoked Bedrock model", 
                            {"response_length": len(response)}, request_id)
            
            return response
            
        except Exception as e:
            bteq_logger.error("BedrockService", "bedrock_invoke_error", 
                            f"Bedrock invocation failed: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise BedrockException(f"Bedrock invocation failed: {str(e)}")
    
    def _create_semantic_analysis_prompt(self, parsed_blocks: List[Dict[str, Any]]) -> str:
        """Create prompt for semantic analysis"""
        
        blocks_summary = []
        for i, block in enumerate(parsed_blocks):
            block_info = {
                "block_id": i,
                "command_type": block.get("command_type"),
                "content_preview": block.get("content", "")[:200] + "..." if len(block.get("content", "")) > 200 else block.get("content", ""),
                "sql_count": len(block.get("sql_statements", [])),
                "metadata": block.get("metadata", {})
            }
            blocks_summary.append(block_info)
        
        prompt = f"""
You are an expert in analyzing Teradata BTEQ scripts for conversion to Apache Airflow DAGs.

Analyze the following BTEQ script blocks and provide semantic understanding:

BTEQ Blocks:
{json.dumps(blocks_summary, indent=2)}

Please provide a JSON response with the following structure:
{{
    "overall_intent": "Brief description of the script's overall purpose",
    "data_flow": "Description of the data flow and transformations",
    "dependencies": ["list", "of", "external", "dependencies"],
    "block_analysis": [
        {{
            "block_id": 0,
            "intent": "What this block is trying to accomplish",
            "business_logic": "Business logic description",
            "technical_complexity": "low|medium|high",
            "airflow_equivalent": "Suggested Airflow operator type",
            "risks": ["potential", "issues", "in", "conversion"]
        }}
    ],
    "conversion_recommendations": {{
        "dag_structure": "Recommended DAG structure",
        "error_handling": "Error handling recommendations",
        "monitoring": "Monitoring and alerting recommendations"
    }}
}}

Focus on understanding the business intent, data transformations, and how to best represent this in Airflow.
"""
        return prompt
    
    def _create_classification_prompt(self, content: str, metadata: Dict[str, Any]) -> str:
        """Create prompt for task classification"""
        
        prompt = f"""
You are an expert in classifying Teradata BTEQ operations for Airflow conversion.

Analyze this BTEQ block and classify its intent:

CONTENT:
{content}

METADATA:
{json.dumps(metadata, indent=2)}

Classify this block into one of these categories:
- sql: Pure SQL operations (SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, MERGE)
- data_movement: Data import/export operations
- control_flow: Conditional logic, branching, loops
- logging: Logging and audit operations
- shell: System commands or external tool invocations

Provide response in JSON format:
{{
    "task_type": "one of the categories above",
    "confidence_score": 0.95,
    "intent": "Brief description of what this task does",
    "description": "Detailed description of the task purpose",
    "parameters": {{
        "key": "value pairs of important parameters"
    }},
    "airflow_operator": "Recommended Airflow operator",
    "complexity": "low|medium|high",
    "dependencies": ["list", "of", "dependencies"],
    "risks": ["potential", "conversion", "risks"]
}}

Be precise and focus on the primary intent of the block.
"""
        return prompt
    
    def _create_generation_prompt(self, task_type: str, description: str, 
                                original_content: str) -> str:
        """Create prompt for script generation"""
        
        prompt = f"""
You are an expert in converting Teradata BTEQ scripts to modern data pipeline components.

Convert this BTEQ task to appropriate script files for Airflow execution:

TASK TYPE: {task_type}
DESCRIPTION: {description}

ORIGINAL BTEQ CONTENT:
{original_content}

Generate appropriate scripts based on the task type:

For SQL tasks: Generate .sql files with parameterized queries
For Python tasks: Generate .py files with proper error handling and logging
For Shell tasks: Generate .sh files with proper error checking

Provide response in JSON format:
{{
    "scripts": [
        {{
            "filename": "script_name.sql",
            "content": "-- SQL content here\\nSELECT * FROM table;",
            "type": "sql",
            "description": "What this script does"
        }},
        {{
            "filename": "helper_script.py",
            "content": "# Python content here\\ndef main():\\n    pass",
            "type": "python",
            "description": "What this script does"
        }}
    ],
    "airflow_task_config": {{
        "operator_type": "PostgresOperator",
        "parameters": {{
            "sql": "script_name.sql",
            "postgres_conn_id": "teradata_default"
        }},
        "retries": 3,
        "retry_delay": 300
    }},
    "notes": "Important notes about the conversion"
}}

Ensure scripts are production-ready with proper error handling, logging, and parameterization.
"""
        return prompt
    
    def _parse_semantic_response(self, response: str, request_id: str) -> Dict[str, Any]:
        """Parse semantic analysis response from Bedrock"""
        try:
            # Extract JSON from response
            json_start = response.find('{')
            json_end = response.rfind('}') + 1
            
            if json_start == -1 or json_end == 0:
                raise ValueError("No JSON found in response")
            
            json_str = response[json_start:json_end]
            result = json.loads(json_str)
            
            # Validate required fields
            required_fields = ["overall_intent", "block_analysis"]
            for field in required_fields:
                if field not in result:
                    result[field] = f"Unknown {field}"
            
            return result
            
        except Exception as e:
            bteq_logger.warning("BedrockService", "semantic_parse_fallback", 
                              f"Failed to parse semantic response, using fallback: {str(e)}", 
                              {"error": str(e)}, request_id)
            
            # Fallback response
            return {
                "overall_intent": "Data processing and transformation",
                "data_flow": "Sequential data operations",
                "dependencies": [],
                "block_analysis": [],
                "conversion_recommendations": {
                    "dag_structure": "Sequential task execution",
                    "error_handling": "Standard Airflow retry mechanisms",
                    "monitoring": "Default Airflow monitoring"
                }
            }
    
    def _parse_classification_response(self, response: str, request_id: str) -> Dict[str, Any]:
        """Parse classification response from Bedrock"""
        try:
            json_start = response.find('{')
            json_end = response.rfind('}') + 1
            
            if json_start == -1 or json_end == 0:
                raise ValueError("No JSON found in response")
            
            json_str = response[json_start:json_end]
            result = json.loads(json_str)
            
            # Validate and set defaults
            result.setdefault("task_type", "sql")
            result.setdefault("confidence_score", 0.5)
            result.setdefault("intent", "Data operation")
            result.setdefault("description", "Database operation")
            result.setdefault("parameters", {})
            result.setdefault("airflow_operator", "PostgresOperator")
            result.setdefault("complexity", "medium")
            result.setdefault("dependencies", [])
            result.setdefault("risks", [])
            
            return result
            
        except Exception as e:
            bteq_logger.warning("BedrockService", "classification_parse_fallback", 
                              f"Failed to parse classification response, using fallback: {str(e)}", 
                              {"error": str(e)}, request_id)
            
            return {
                "task_type": "sql",
                "confidence_score": 0.5,
                "intent": "Database operation",
                "description": "SQL database operation",
                "parameters": {},
                "airflow_operator": "PostgresOperator",
                "complexity": "medium",
                "dependencies": [],
                "risks": ["Unknown conversion complexity"]
            }
    
    def _parse_generation_response(self, response: str, request_id: str) -> Dict[str, Any]:
        """Parse script generation response from Bedrock"""
        try:
            json_start = response.find('{')
            json_end = response.rfind('}') + 1
            
            if json_start == -1 or json_end == 0:
                raise ValueError("No JSON found in response")
            
            json_str = response[json_start:json_end]
            result = json.loads(json_str)
            
            # Validate structure
            result.setdefault("scripts", [])
            result.setdefault("airflow_task_config", {})
            result.setdefault("notes", "Generated script")
            
            return result
            
        except Exception as e:
            bteq_logger.warning("BedrockService", "generation_parse_fallback", 
                              f"Failed to parse generation response, using fallback: {str(e)}", 
                              {"error": str(e)}, request_id)
            
            return {
                "scripts": [],
                "airflow_task_config": {
                    "operator_type": "PostgresOperator",
                    "parameters": {},
                    "retries": 3,
                    "retry_delay": 300
                },
                "notes": "Fallback script generation"
            }