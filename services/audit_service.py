from typing import Dict, Any, List
from datetime import datetime
from utils.logger import bteq_logger
import json

class AuditService:
    """Service for audit trail and traceability"""
    
    def __init__(self):
        self.audit_log: List[Dict[str, Any]] = []
    
    async def log_processing_step(self, request_id: str, step: str, status: str, 
                                data: Dict[str, Any] = None):
        """Log a processing step for audit trail"""
        
        audit_entry = {
            "request_id": request_id,
            "step": step,
            "status": status,
            "timestamp": datetime.now().isoformat(),
            "data": data or {}
        }
        
        self.audit_log.append(audit_entry)
        
        bteq_logger.info("AuditService", "audit_logged", 
                        f"Logged audit entry for step: {step}", 
                        audit_entry, request_id)
    
    def get_audit_trail(self, request_id: str) -> List[Dict[str, Any]]:
        """Get audit trail for a specific request"""
        return [entry for entry in self.audit_log if entry["request_id"] == request_id]
    
    async def generate_audit_report(self, request_id: str) -> str:
        """Generate a comprehensive audit report"""
        
        audit_entries = self.get_audit_trail(request_id)
        
        report = f"""
# BTEQ-to-Airflow Conversion Audit Report
Request ID: {request_id}
Generated: {datetime.now().isoformat()}

## Processing Steps
"""
        
        for entry in audit_entries:
            report += f"""
### {entry['step']} - {entry['status']}
- Timestamp: {entry['timestamp']}
- Data: {json.dumps(entry['data'], indent=2)}
"""
        
        return report