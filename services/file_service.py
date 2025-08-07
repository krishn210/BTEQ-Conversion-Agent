import os
import zipfile
from typing import List, Dict, Any
from core.models import ProcessingResult, AirflowDAG, GeneratedScript
from utils.helpers import write_file_content, sanitize_filename
from utils.logger import bteq_logger
from config.settings import settings

class FileService:
    """Service for file operations"""
    
    def __init__(self):
        self.output_dir = settings.OUTPUT_DIR
        os.makedirs(self.output_dir, exist_ok=True)
    
    async def save_processing_output(self, result: ProcessingResult, dag: AirflowDAG, 
                                   dag_file_content: str, request_id: str) -> Dict[str, str]:
        """Save all processing output to files"""
        
        bteq_logger.info("FileService", "saving_output", 
                        "Saving processing output to files", 
                        {"request_id": request_id}, request_id)
        
        # Create request-specific directory
        request_dir = os.path.join(self.output_dir, request_id)
        os.makedirs(request_dir, exist_ok=True)
        
        output_files = {}
        
        try:
            # Save DAG file
            dag_filename = f"{sanitize_filename(dag.dag_id)}.py"
            dag_path = os.path.join(request_dir, dag_filename)
            await write_file_content(dag_path, dag_file_content)
            output_files["dag_file"] = dag_path
            
            # Save generated scripts
            scripts_dir = os.path.join(request_dir, "scripts")
            os.makedirs(scripts_dir, exist_ok=True)
            
            for script in result.generated_scripts:
                script_path = os.path.join(scripts_dir, script.filename)
                await write_file_content(script_path, script.content)
                output_files[f"script_{script.id}"] = script_path
            
            # Save processing summary
            summary = {
                "request_id": request_id,
                "dag_id": dag.dag_id,
                "total_tasks": len(dag.tasks),
                "generated_scripts": len(result.generated_scripts),
                "processing_completed": result.updated_at.isoformat()
            }
            
            summary_path = os.path.join(request_dir, "processing_summary.json")
            await write_file_content(summary_path, str(summary))
            output_files["summary"] = summary_path
            
            bteq_logger.info("FileService", "output_saved", 
                           f"Saved {len(output_files)} output files", 
                           {"file_count": len(output_files), "output_dir": request_dir}, request_id)
            
            return output_files
            
        except Exception as e:
            bteq_logger.error("FileService", "save_error", 
                            f"Failed to save output files: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise
    
    async def create_output_zip(self, result: ProcessingResult, request_id: str) -> str:
        """Create ZIP file with all output files"""
        
        request_dir = os.path.join(self.output_dir, request_id)
        zip_path = os.path.join(self.output_dir, f"{request_id}_output.zip")
        
        if not os.path.exists(request_dir):
            raise FileNotFoundError("Output directory not found")
        
        with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zipf:
            for root, dirs, files in os.walk(request_dir):
                for file in files:
                    file_path = os.path.join(root, file)
                    arcname = os.path.relpath(file_path, request_dir)
                    zipf.write(file_path, arcname)
        
        bteq_logger.info("FileService", "zip_created", 
                        f"Created output ZIP: {zip_path}", 
                        {"zip_path": zip_path}, request_id)
        
        return zip_path