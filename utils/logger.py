import logging
from typing import Dict, Any, Optional, List
from datetime import datetime
from core.models import LogEntry
import json

class BTEQTranslatorLogger:
    """Enhanced logger for BTEQ Translator with frontend integration"""
    
    def __init__(self):
        self.logger = logging.getLogger("BTEQTranslator")
        self.log_entries: List[LogEntry] = []
        self.websocket_connections: List = []
    
    def add_websocket_connection(self, websocket):
        """Add WebSocket connection for real-time logging"""
        self.websocket_connections.append(websocket)
    
    def remove_websocket_connection(self, websocket):
        """Remove WebSocket connection"""
        if websocket in self.websocket_connections:
            self.websocket_connections.remove(websocket)
    
    async def _broadcast_to_frontend(self, log_entry: LogEntry):
        """Broadcast log entry to connected frontends"""
        if self.websocket_connections:
            message = {
                "type": "log",
                "data": {
                    "timestamp": log_entry.timestamp.isoformat(),
                    "level": log_entry.level,
                    "agent": log_entry.agent,
                    "step": log_entry.step,
                    "message": log_entry.message,
                    "data": log_entry.data,
                    "request_id": log_entry.request_id
                }
            }
            
            # Send to all connected clients
            disconnected = []
            for connection in self.websocket_connections:
                try:
                    await connection.send_text(json.dumps(message))
                except Exception as e:
                    self.logger.warning(f"Failed to send log to frontend: {e}")
                    disconnected.append(connection)
            
            # Remove disconnected clients
            for conn in disconnected:
                self.remove_websocket_connection(conn)
    
    def log(self, level: str, agent: str, step: str, message: str, 
            data: Optional[Dict[str, Any]] = None, request_id: str = ""):
        """Log a message with structured data"""
        
        log_entry = LogEntry(
            level=level.upper(),
            agent=agent,
            step=step,
            message=message,
            data=data,
            request_id=request_id
        )
        
        # Store for audit trail
        self.log_entries.append(log_entry)
        
        # Log to standard logger
        log_message = f"[{agent}:{step}] {message}"
        if data:
            log_message += f" | Data: {json.dumps(data, default=str)}"
        
        getattr(self.logger, level.lower())(log_message)
        
        # Broadcast to frontend (async, so we'll handle this separately)
        return log_entry
    
    def info(self, agent: str, step: str, message: str, 
             data: Optional[Dict[str, Any]] = None, request_id: str = ""):
        return self.log("INFO", agent, step, message, data, request_id)
    
    def debug(self, agent: str, step: str, message: str, 
              data: Optional[Dict[str, Any]] = None, request_id: str = ""):
        return self.log("DEBUG", agent, step, message, data, request_id)
    
    def warning(self, agent: str, step: str, message: str, 
                data: Optional[Dict[str, Any]] = None, request_id: str = ""):
        return self.log("WARNING", agent, step, message, data, request_id)
    
    def error(self, agent: str, step: str, message: str, 
              data: Optional[Dict[str, Any]] = None, request_id: str = ""):
        return self.log("ERROR", agent, step, message, data, request_id)
    
    def get_logs_for_request(self, request_id: str) -> List[LogEntry]:
        """Get all log entries for a specific request"""
        return [entry for entry in self.log_entries if entry.request_id == request_id]
    
    def clear_logs(self, request_id: Optional[str] = None):
        """Clear logs for a specific request or all logs"""
        if request_id:
            self.log_entries = [entry for entry in self.log_entries 
                              if entry.request_id != request_id]
        else:
            self.log_entries.clear()

# Global logger instance
bteq_logger = BTEQTranslatorLogger()