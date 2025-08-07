from fastapi import APIRouter, HTTPException, UploadFile, File, Form, BackgroundTasks
from fastapi.responses import JSONResponse, FileResponse
from typing import Dict, Any, Optional, List
import json
import os
from datetime import datetime

from core.models import BTEQScript, ProcessingRequest, ProcessingResult, ProcessingStatus
from agents.parsing_agent import ParsingAgent
from agents.classification_agent import TaskClassificationAgent
from agents.generator_agent import GeneratorAgent
from agents.dag_builder_agent import DAGBuilderAgent
from services.audit_service import AuditService
from services.file_service import FileService
from utils.logger import bteq_logger
from utils.helpers import generate_file_hash
from config.settings import settings

router = APIRouter()

# Initialize agents and services
parsing_agent = ParsingAgent()
classification_agent = TaskClassificationAgent()
generator_agent = GeneratorAgent()
dag_builder_agent = DAGBuilderAgent()
audit_service = AuditService()
file_service = FileService()

# In-memory storage for processing results (in production, use Redis or database)
processing_results: Dict[str, ProcessingResult] = {}

@router.post("/upload-script", response_model=Dict[str, Any])
async def upload_bteq_script(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...),
    options: str = Form("{}")
):
    """Upload and process a BTEQ script"""
    
    try:
        # Validate file
        if not file.filename.endswith(('.bteq', '.sql', '.txt')):
            raise HTTPException(status_code=400, detail="Invalid file type. Expected .bteq, .sql, or .txt")
        
        # Read file content
        content = await file.read()
        content_str = content.decode('utf-8')
        
        if len(content_str) > settings.MAX_FILE_SIZE:
            raise HTTPException(status_code=400, detail="File too large")
        
        # Parse options
        try:
            options_dict = json.loads(options)
        except json.JSONDecodeError:
            options_dict = {}
        
        # Create BTEQ script object
        script = BTEQScript(
            name=file.filename,
            content=content_str,
            metadata={
                "file_size": len(content_str),
                "file_hash": generate_file_hash(content_str),
                "upload_timestamp": datetime.now().isoformat()
            }
        )
        
        # Create processing request
        request = ProcessingRequest(script=script, options=options_dict)
        
        # Initialize processing result
        result = ProcessingResult(
            script_id=script.id,
            status=ProcessingStatus.PENDING
        )
        processing_results[result.request_id] = result
        
        # Start background processing
        background_tasks.add_task(
            process_bteq_script_background, 
            request, 
            result.request_id
        )
        
        bteq_logger.info("APIRoutes", "script_uploaded", 
                        f"BTEQ script uploaded: {file.filename}", 
                        {"script_id": script.id, "request_id": result.request_id}, 
                        result.request_id)
        
        return {
            "request_id": result.request_id,
            "script_id": script.id,
            "status": "processing",
            "message": "BTEQ script uploaded successfully. Processing started."
        }
        
    except Exception as e:
        bteq_logger.error("APIRoutes", "upload_error", 
                         f"Script upload failed: {str(e)}", 
                         {"error": str(e)}, "")
        raise HTTPException(status_code=500, detail=f"Upload failed: {str(e)}")

@router.get("/processing-status/{request_id}", response_model=Dict[str, Any])
async def get_processing_status(request_id: str):
    """Get processing status for a request"""
    
    if request_id not in processing_results:
        raise HTTPException(status_code=404, detail="Request not found")
    
    result = processing_results[request_id]
    
    # Get recent logs for this request
    recent_logs = bteq_logger.get_logs_for_request(request_id)[-10:]  # Last 10 logs
    
    return {
        "request_id": request_id,
        "status": result.status.value,
        "script_id": result.script_id,
        "progress": {
            "parsed_blocks": len(result.parsed_blocks),
            "classified_tasks": len(result.classified_tasks),
            "generated_scripts": len(result.generated_scripts),
            "dag_ready": result.dag is not None
        },
        "recent_logs": [
            {
                "timestamp": log.timestamp.isoformat(),
                "level": log.level,
                "agent": log.agent,
                "step": log.step,
                "message": log.message
            }
            for log in recent_logs
        ],
        "updated_at": result.updated_at.isoformat()
    }

@router.get("/processing-result/{request_id}", response_model=ProcessingResult)
async def get_processing_result(request_id: str):
    """Get complete processing result"""
    
    if request_id not in processing_results:
        raise HTTPException(status_code=404, detail="Request not found")
    
    result = processing_results[request_id]
    
    if result.status == ProcessingStatus.IN_PROGRESS:
        raise HTTPException(status_code=202, detail="Processing still in progress")
    
    return result

@router.post("/approve-task/{request_id}/{task_id}", response_model=Dict[str, Any])
async def approve_task(request_id: str, task_id: str, feedback: Dict[str, Any] = None):
    """Approve a classified task with optional feedback"""
    
    if request_id not in processing_results:
        raise HTTPException(status_code=404, detail="Request not found")
    
    result = processing_results[request_id]
    
    # Find the task
    task = None
    for t in result.classified_tasks:
        if t.id == task_id:
            task = t
            break
    
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    try:
        # Apply feedback if provided
        if feedback:
            task = await classification_agent.reclassify_task(task, feedback, request_id)
            # Update the task in the result
            for i, t in enumerate(result.classified_tasks):
                if t.id == task_id:
                    result.classified_tasks[i] = task
                    break
        
        # Mark as approved
        task.parameters["approved"] = True
        task.parameters["approval_timestamp"] = datetime.now().isoformat()
        
        bteq_logger.info("APIRoutes", "task_approved", 
                        f"Task {task.name} approved", 
                        {"task_id": task_id, "has_feedback": feedback is not None}, 
                        request_id)
        
        return {
            "message": f"Task {task.name} approved successfully",
            "task_id": task_id,
            "updated_task": task.dict()
        }
        
    except Exception as e:
        bteq_logger.error("APIRoutes", "approval_error", 
                         f"Task approval failed: {str(e)}", 
                         {"task_id": task_id, "error": str(e)}, request_id)
        raise HTTPException(status_code=500, detail=f"Approval failed: {str(e)}")

@router.post("/generate-scripts/{request_id}", response_model=Dict[str, Any])
async def generate_scripts(request_id: str, background_tasks: BackgroundTasks):
    """Generate scripts for approved tasks"""
    
    if request_id not in processing_results:
        raise HTTPException(status_code=404, detail="Request not found")
    
    result = processing_results[request_id]
    
    # Check if we have approved tasks
    approved_tasks = [task for task in result.classified_tasks 
                     if task.parameters.get("approved", False)]
    
    if not approved_tasks:
        raise HTTPException(status_code=400, detail="No approved tasks found")
    
    # Start script generation in background
    background_tasks.add_task(
        generate_scripts_background,
        request_id,
        approved_tasks
    )
    
    bteq_logger.info("APIRoutes", "script_generation_started", 
                    f"Script generation started for {len(approved_tasks)} approved tasks", 
                    {"approved_task_count": len(approved_tasks)}, request_id)
    
    return {
        "message": "Script generation started",
        "approved_tasks": len(approved_tasks),
        "request_id": request_id
    }

@router.post("/generate-dag/{request_id}", response_model=Dict[str, Any])
async def generate_dag(request_id: str, dag_options: Dict[str, Any] = None):
    """Generate Airflow DAG from processed tasks and scripts"""
    
    if request_id not in processing_results:
        raise HTTPException(status_code=404, detail="Request not found")
    
    result = processing_results[request_id]
    
    if not result.generated_scripts:
        raise HTTPException(status_code=400, detail="No generated scripts found. Generate scripts first.")
    
    try:
        # Generate DAG
        dag_options = dag_options or {}
        script_name = result.classified_tasks[0].original_block.content.split('\n')[0] if result.classified_tasks else "unknown"
        
        dag = await dag_builder_agent.build_dag(
            script_name, 
            result.classified_tasks,
            result.generated_scripts,
            dag_options,
            request_id
        )
        
        # Generate DAG file content
        dag_file_content = await dag_builder_agent.generate_dag_file(
            dag, 
            result.generated_scripts, 
            request_id
        )
        
        # Save DAG and scripts to files
        output_files = await file_service.save_processing_output(
            result, dag, dag_file_content, request_id
        )
        
        # Update result
        result.dag = dag
        result.status = ProcessingStatus.COMPLETED
        result.updated_at = datetime.now()
        
        bteq_logger.info("APIRoutes", "dag_generated", 
                        f"DAG {dag.dag_id} generated successfully", 
                        {"dag_id": dag.dag_id, "task_count": len(dag.tasks)}, request_id)
        
        return {
            "message": "DAG generated successfully",
            "dag_id": dag.dag_id,
            "task_count": len(dag.tasks),
            "output_files": output_files,
            "request_id": request_id
        }
        
    except Exception as e:
        result.status = ProcessingStatus.FAILED
        bteq_logger.error("APIRoutes", "dag_generation_error", 
                         f"DAG generation failed: {str(e)}", 
                         {"error": str(e)}, request_id)
        raise HTTPException(status_code=500, detail=f"DAG generation failed: {str(e)}")

@router.get("/download-output/{request_id}")
async def download_output(request_id: str):
    """Download generated output files as ZIP"""
    
    if request_id not in processing_results:
        raise HTTPException(status_code=404, detail="Request not found")
    
    result = processing_results[request_id]
    
    if result.status != ProcessingStatus.COMPLETED or not result.dag:
        raise HTTPException(status_code=400, detail="Processing not completed or no output available")
    
    try:
        # Create ZIP file with all outputs
        zip_path = await file_service.create_output_zip(result, request_id)
        
        return FileResponse(
            zip_path,
            media_type="application/zip",
            filename=f"bteq_conversion_{request_id}.zip"
        )
        
    except Exception as e:
        bteq_logger.error("APIRoutes", "download_error", 
                         f"Download failed: {str(e)}", 
                         {"error": str(e)}, request_id)
        raise HTTPException(status_code=500, detail=f"Download failed: {str(e)}")

@router.get("/logs/{request_id}")
async def get_logs(request_id: str, level: str = "INFO"):
    """Get logs for a specific request"""
    
    logs = bteq_logger.get_logs_for_request(request_id)
    
    # Filter by level if specified
    if level != "ALL":
        logs = [log for log in logs if log.level == level.upper()]
    
    return {
        "request_id": request_id,
        "log_count": len(logs),
        "logs": [
            {
                "timestamp": log.timestamp.isoformat(),
                "level": log.level,
                "agent": log.agent,
                "step": log.step,
                "message": log.message,
                "data": log.data
            }
            for log in logs
        ]
    }

# Background task functions

async def process_bteq_script_background(request: ProcessingRequest, request_id: str):
    """Background task to process BTEQ script"""
    
    result = processing_results[request_id]
    result.status = ProcessingStatus.IN_PROGRESS
    result.updated_at = datetime.now()
    
    try:
        # Step 1: Parse BTEQ script
        bteq_logger.info("BackgroundProcessing", "parsing_start", 
                        "Starting BTEQ script parsing", request_id=request_id)
        
        parsed_blocks = await parsing_agent.parse(request.script.content, request_id)
        result.parsed_blocks = parsed_blocks
        result.updated_at = datetime.now()
        
        # Step 2: Classify tasks
        bteq_logger.info("BackgroundProcessing", "classification_start", 
                        "Starting task classification", request_id=request_id)
        
        classified_tasks = await classification_agent.classify_tasks(parsed_blocks, request_id)
        result.classified_tasks = classified_tasks
        result.updated_at = datetime.now()
        
        # Update status - waiting for human approval
        result.status = ProcessingStatus.PENDING
        
        bteq_logger.info("BackgroundProcessing", "processing_complete", 
                        "Initial processing completed, awaiting human approval", 
                        {"parsed_blocks": len(parsed_blocks), "classified_tasks": len(classified_tasks)}, 
                        request_id)
        
        # Log to audit service
        await audit_service.log_processing_step(
            request_id, "initial_processing", "completed", 
            {"parsed_blocks": len(parsed_blocks), "classified_tasks": len(classified_tasks)}
        )
        
    except Exception as e:
        result.status = ProcessingStatus.FAILED
        result.updated_at = datetime.now()
        
        bteq_logger.error("BackgroundProcessing", "processing_error", 
                         f"Background processing failed: {str(e)}", 
                         {"error": str(e)}, request_id)
        
        await audit_service.log_processing_step(
            request_id, "initial_processing", "failed", {"error": str(e)}
        )

async def generate_scripts_background(request_id: str, approved_tasks: List):
    """Background task to generate scripts"""
    
    result = processing_results[request_id]
    
    try:
        bteq_logger.info("BackgroundProcessing", "script_generation_start", 
                        "Starting script generation", request_id=request_id)
        
        generated_scripts = await generator_agent.generate_scripts(approved_tasks, request_id)
        result.generated_scripts = generated_scripts
        result.updated_at = datetime.now()
        
        bteq_logger.info("BackgroundProcessing", "script_generation_complete", 
                        f"Script generation completed: {len(generated_scripts)} scripts generated", 
                        {"generated_script_count": len(generated_scripts)}, request_id)
        
        await audit_service.log_processing_step(
            request_id, "script_generation", "completed", 
            {"generated_scripts": len(generated_scripts)}
        )
        
    except Exception as e:
        bteq_logger.error("BackgroundProcessing", "script_generation_error", 
                         f"Script generation failed: {str(e)}", 
                         {"error": str(e)}, request_id)
        
        await audit_service.log_processing_step(
            request_id, "script_generation", "failed", {"error": str(e)}
        )