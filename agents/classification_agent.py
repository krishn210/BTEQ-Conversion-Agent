from typing import List, Dict, Any
from core.models import ParsedBlock, ClassifiedTask, TaskType
from core.exceptions import ClassificationException
from services.bedrock_service import BedrockService
from utils.logger import bteq_logger
import re

class TaskClassificationAgent:
    """Agent responsible for classifying BTEQ blocks into task types"""
    
    def __init__(self):
        self.bedrock_service = BedrockService()
        
        # Rule-based classification patterns
        self.classification_rules = {
            TaskType.SQL: [
                r'\b(SELECT|INSERT|UPDATE|DELETE|CREATE|DROP|MERGE|ALTER)\b',
                r'\bFROM\s+\w+',
                r'\bWHERE\b',
                r'\bGROUP\s+BY\b',
                r'\bORDER\s+BY\b'
            ],
            TaskType.DATA_MOVEMENT: [
                r'\.IMPORT\b',
                r'\.EXPORT\b',
                r'\bFILE\s*=',
                r'\bVARTEXT\b',
                r'\bDATA\b'
            ],
            TaskType.CONTROL_FLOW: [
                r'\.IF\b',
                r'\.GOTO\b',
                r'\.LABEL\b',
                r'\bERRORCODE\b',
                r'\bACTIVITYCOUNT\b'
            ],
            TaskType.LOGGING: [
                r'\bINSERT\s+INTO\s+.*log',
                r'\bAUDIT\b',
                r'\bTRACE\b',
                r'\.SET\s+.*LOG',
                r'ERROR_TABLE'
            ],
            TaskType.SHELL: [
                r'\.OS\b',
                r'\.RUN\s+FILE',
                r'\bSYSTEM\b',
                r'\bEXEC\b.*\bSP_',
                r'\.COMPILE\b'
            ]
        }
    
    async def classify_tasks(self, parsed_blocks: List[ParsedBlock], 
                           request_id: str) -> List[ClassifiedTask]:
        """Classify all parsed blocks into tasks"""
        
        bteq_logger.info("ClassificationAgent", "classification_start", 
                        f"Starting classification of {len(parsed_blocks)} blocks", 
                        {"block_count": len(parsed_blocks)}, request_id)
        
        try:
            classified_tasks = []
            
            for i, block in enumerate(parsed_blocks):
                bteq_logger.debug("ClassificationAgent", "classifying_block", 
                                f"Classifying block {i+1}/{len(parsed_blocks)}", 
                                {"block_id": block.id, "command_type": str(block.command_type)}, 
                                request_id)
                
                task = await self._classify_single_block(block, request_id)
                classified_tasks.append(task)
            
            bteq_logger.info("ClassificationAgent", "classification_complete", 
                           f"Successfully classified {len(classified_tasks)} tasks", 
                           {"task_types": self._get_task_type_distribution(classified_tasks)}, 
                           request_id)
            
            return classified_tasks
            
        except Exception as e:
            bteq_logger.error("ClassificationAgent", "classification_error", 
                            f"Task classification failed: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise ClassificationException(f"Task classification failed: {str(e)}")
    
    async def _classify_single_block(self, block: ParsedBlock, request_id: str) -> ClassifiedTask:
        """Classify a single parsed block"""
        
        # First, try rule-based classification
        rule_based_result = self._rule_based_classification(block)
        
        # Then, enhance with AI-based classification
        ai_result = await self._ai_based_classification(block, request_id)
        
        # Combine results
        final_classification = self._combine_classification_results(
            rule_based_result, ai_result, block, request_id
        )
        
        return final_classification
    
    def _rule_based_classification(self, block: ParsedBlock) -> Dict[str, Any]:
        """Perform rule-based classification"""
        
        content = block.content.upper()
        scores = {}
        
        # Calculate scores for each task type
        for task_type, patterns in self.classification_rules.items():
            score = 0
            matched_patterns = []
            
            for pattern in patterns:
                matches = re.findall(pattern, content, re.IGNORECASE)
                if matches:
                    score += len(matches)
                    matched_patterns.append(pattern)
            
            scores[task_type] = {
                "score": score,
                "matched_patterns": matched_patterns
            }
        
        # Determine best match
        best_type = max(scores.keys(), key=lambda k: scores[k]["score"])
        best_score = scores[best_type]["score"]
        
        # Calculate confidence based on score and patterns
        total_patterns = sum(len(patterns) for patterns in self.classification_rules.values())
        confidence = min(best_score / max(total_patterns * 0.3, 1), 1.0)  # Cap at 1.0
        
        return {
            "task_type": best_type,
            "confidence": confidence,
            "rule_scores": scores,
            "method": "rule_based"
        }
    
    async def _ai_based_classification(self, block: ParsedBlock, request_id: str) -> Dict[str, Any]:
        """Perform AI-based classification using Bedrock"""
        
        try:
            result = await self.bedrock_service.classify_task_intent(
                block.content, 
                block.metadata, 
                request_id
            )
            
            # Convert task_type string to TaskType enum
            task_type_str = result.get("task_type", "sql")
            try:
                task_type = TaskType(task_type_str)
            except ValueError:
                task_type = TaskType.SQL  # Default fallback
            
            return {
                "task_type": task_type,
                "confidence": result.get("confidence_score", 0.5),
                "intent": result.get("intent", ""),
                "description": result.get("description", ""),
                "parameters": result.get("parameters", {}),
                "airflow_operator": result.get("airflow_operator", "PostgresOperator"),
                "complexity": result.get("complexity", "medium"),
                "dependencies": result.get("dependencies", []),
                "risks": result.get("risks", []),
                "method": "ai_based"
            }
            
        except Exception as e:
            bteq_logger.warning("ClassificationAgent", "ai_classification_fallback", 
                              f"AI classification failed, using fallback: {str(e)}", 
                              {"error": str(e)}, request_id)
            
            # Fallback to basic classification
            return {
                "task_type": TaskType.SQL,
                "confidence": 0.3,
                "intent": "Database operation",
                "description": "SQL database operation",
                "parameters": {},
                "airflow_operator": "PostgresOperator",
                "complexity": "medium",
                "dependencies": [],
                "risks": ["AI classification unavailable"],
                "method": "fallback"
            }
    
    def _combine_classification_results(self, rule_result: Dict[str, Any], 
                                      ai_result: Dict[str, Any], 
                                      block: ParsedBlock, 
                                      request_id: str) -> ClassifiedTask:
        """Combine rule-based and AI-based classification results"""
        
        # Weight the results (AI gets higher weight if confidence is high)
        ai_weight = ai_result["confidence"]
        rule_weight = rule_result["confidence"]
        
        # Choose final task type
        if ai_weight > 0.7:
            final_task_type = ai_result["task_type"]
            final_confidence = ai_result["confidence"]
        elif rule_weight > ai_weight:
            final_task_type = rule_result["task_type"]
            final_confidence = rule_result["confidence"]
        else:
            final_task_type = ai_result["task_type"]
            final_confidence = (ai_weight + rule_weight) / 2
        
        # Generate task name
        task_name = self._generate_task_name(final_task_type, block, ai_result)
        
        # Extract dependencies
        dependencies = list(set(
            block.dependencies + 
            ai_result.get("dependencies", [])
        ))
        
        # Combine parameters
        parameters = {
            **block.metadata,
            **ai_result.get("parameters", {}),
            "airflow_operator": ai_result.get("airflow_operator", "PostgresOperator"),
            "complexity": ai_result.get("complexity", "medium"),
            "original_command": str(block.command_type) if block.command_type else None,
            "rule_classification": rule_result["task_type"].value,
            "ai_classification": ai_result["task_type"].value,
            "classification_methods": [rule_result["method"], ai_result["method"]]
        }
        
        classified_task = ClassifiedTask(
            task_type=final_task_type,
            name=task_name,
            description=ai_result.get("description", f"{final_task_type.value} operation"),
            original_block=block,
            intent=ai_result.get("intent", f"Perform {final_task_type.value} operation"),
            dependencies=dependencies,
            parameters=parameters,
            confidence_score=final_confidence
        )
        
        bteq_logger.debug("ClassificationAgent", "task_classified", 
                         f"Classified task: {task_name}", 
                         {
                             "task_type": final_task_type.value,
                             "confidence": final_confidence,
                             "rule_type": rule_result["task_type"].value,
                             "ai_type": ai_result["task_type"].value
                         }, request_id)
        
        return classified_task
    
    def _generate_task_name(self, task_type: TaskType, block: ParsedBlock, 
                          ai_result: Dict[str, Any]) -> str:
        """Generate a descriptive task name"""
        
        base_names = {
            TaskType.SQL: "sql_operation",
            TaskType.DATA_MOVEMENT: "data_transfer",
            TaskType.CONTROL_FLOW: "control_flow",
            TaskType.LOGGING: "logging_operation",
            TaskType.SHELL: "shell_command"
        }
        
        base_name = base_names.get(task_type, "unknown_task")
        
        # Try to make it more specific based on content
        content_lower = block.content.lower()
        
        if task_type == TaskType.SQL:
            if "select" in content_lower:
                base_name = "sql_select"
            elif "insert" in content_lower:
                base_name = "sql_insert"
            elif "update" in content_lower:
                base_name = "sql_update"
            elif "delete" in content_lower:
                base_name = "sql_delete"
            elif "merge" in content_lower:
                base_name = "sql_merge"
            elif "create" in content_lower:
                base_name = "sql_create"
            elif "drop" in content_lower:
                base_name = "sql_drop"
        
        elif task_type == TaskType.DATA_MOVEMENT:
            if ".import" in content_lower:
                base_name = "data_import"
            elif ".export" in content_lower:
                base_name = "data_export"
        
        elif task_type == TaskType.CONTROL_FLOW:
            if ".if" in content_lower:
                base_name = "conditional_check"
            elif ".goto" in content_lower:
                base_name = "goto_operation"
            elif ".label" in content_lower:
                base_name = "label_marker"
        
        # Add line number for uniqueness
        line_suffix = f"_line_{block.line_start}"
        
        return f"{base_name}{line_suffix}"
    
    def _get_task_type_distribution(self, tasks: List[ClassifiedTask]) -> Dict[str, int]:
        """Get distribution of task types for logging"""
        distribution = {}
        for task in tasks:
            task_type = task.task_type.value
            distribution[task_type] = distribution.get(task_type, 0) + 1
        return distribution
    
    def validate_classification(self, task: ClassifiedTask, request_id: str) -> bool:
        """Validate that a classification makes sense"""
        
        try:
            # Basic validation checks
            if task.confidence_score < 0.1:
                bteq_logger.warning("ClassificationAgent", "low_confidence_classification", 
                                  f"Task {task.name} has very low confidence: {task.confidence_score}", 
                                  {"task_id": task.id, "confidence": task.confidence_score}, 
                                  request_id)
                return False
            
            # Check if task type matches original command type
            if task.original_block.command_type:
                command_str = str(task.original_block.command_type).lower()
                if ".import" in command_str or ".export" in command_str:
                    if task.task_type != TaskType.DATA_MOVEMENT:
                        bteq_logger.warning("ClassificationAgent", "classification_mismatch", 
                                          f"Data movement command classified as {task.task_type.value}", 
                                          {"task_id": task.id, "command": command_str}, 
                                          request_id)
                        return False
                
                elif ".if" in command_str or ".goto" in command_str or ".label" in command_str:
                    if task.task_type != TaskType.CONTROL_FLOW:
                        bteq_logger.warning("ClassificationAgent", "classification_mismatch", 
                                          f"Control flow command classified as {task.task_type.value}", 
                                          {"task_id": task.id, "command": command_str}, 
                                          request_id)
                        return False
            
            # Validate dependencies
            if len(task.dependencies) > 50:  # Arbitrary threshold
                bteq_logger.warning("ClassificationAgent", "too_many_dependencies", 
                                  f"Task {task.name} has {len(task.dependencies)} dependencies", 
                                  {"task_id": task.id, "dependency_count": len(task.dependencies)}, 
                                  request_id)
            
            bteq_logger.debug("ClassificationAgent", "classification_validated", 
                            f"Task {task.name} passed validation", 
                            {"task_id": task.id, "task_type": task.task_type.value}, 
                            request_id)
            
            return True
            
        except Exception as e:
            bteq_logger.error("ClassificationAgent", "validation_error", 
                            f"Classification validation failed: {str(e)}", 
                            {"task_id": task.id, "error": str(e)}, request_id)
            return False
    
    async def reclassify_task(self, task: ClassifiedTask, feedback: Dict[str, Any], 
                            request_id: str) -> ClassifiedTask:
        """Reclassify a task based on human feedback"""
        
        bteq_logger.info("ClassificationAgent", "reclassification_start", 
                        f"Reclassifying task {task.name} based on feedback", 
                        {"task_id": task.id, "feedback_keys": list(feedback.keys())}, 
                        request_id)
        
        try:
            # Update task type if provided
            if "task_type" in feedback:
                try:
                    new_task_type = TaskType(feedback["task_type"])
                    task.task_type = new_task_type
                except ValueError:
                    bteq_logger.warning("ClassificationAgent", "invalid_task_type", 
                                      f"Invalid task type in feedback: {feedback['task_type']}", 
                                      {"task_id": task.id}, request_id)
            
            # Update other attributes
            if "description" in feedback:
                task.description = feedback["description"]
            
            if "intent" in feedback:
                task.intent = feedback["intent"]
            
            if "parameters" in feedback:
                task.parameters.update(feedback["parameters"])
            
            # Mark as human-validated
            task.parameters["human_validated"] = True
            task.parameters["validation_timestamp"] = str(bteq_logger.log_entries[-1].timestamp)
            task.confidence_score = min(task.confidence_score + 0.2, 1.0)  # Boost confidence
            
            bteq_logger.info("ClassificationAgent", "reclassification_complete", 
                           f"Successfully reclassified task {task.name}", 
                           {"task_id": task.id, "new_type": task.task_type.value}, 
                           request_id)
            
            return task
            
        except Exception as e:
            bteq_logger.error("ClassificationAgent", "reclassification_error", 
                            f"Task reclassification failed: {str(e)}", 
                            {"task_id": task.id, "error": str(e)}, request_id)
            raise ClassificationException(f"Task reclassification failed: {str(e)}")