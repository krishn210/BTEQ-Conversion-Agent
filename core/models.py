from pydantic import BaseModel, Field
from typing import List, Dict, Optional, Any, Union
from enum import Enum
from datetime import datetime
import uuid

class TaskType(str, Enum):
    SQL = "sql"
    DATA_MOVEMENT = "data_movement"
    CONTROL_FLOW = "control_flow"
    LOGGING = "logging"
    SHELL = "shell"

class BTEQCommand(str, Enum):
    LOGON = ".LOGON"
    LOGOFF = ".LOGOFF"
    IMPORT = ".IMPORT"
    EXPORT = ".EXPORT"
    IF = ".IF"
    GOTO = ".GOTO"
    LABEL = ".LABEL"
    RUN_FILE = ".RUN FILE"
    QUIT = ".QUIT"
    SET = ".SET"
    BEGIN = ".BEGIN"
    END = ".END"
    COMPILE = ".COMPILE"
    OS = ".OS"
    WIDTH = ".WIDTH"
    SESSIONS = ".SESSIONS"
    MAXERROR = ".MAXERROR"
    ERRORLEVEL = ".ERRORLEVEL"
    REPEAT = ".REPEAT"
    WHILE = ".WHILE"
    FOR = ".FOR"
    REMARK = ".REMARK"
    REM = ".REM"

class ProcessingStatus(str, Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    APPROVED = "approved"
    REJECTED = "rejected"

class BTEQScript(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    name: str
    content: str
    uploaded_at: datetime = Field(default_factory=datetime.now)
    metadata: Dict[str, Any] = Field(default_factory=dict)

class ParsedBlock(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    line_start: int
    line_end: int
    content: str
    command_type: Optional[BTEQCommand] = None
    sql_statements: List[str] = Field(default_factory=list)
    dependencies: List[str] = Field(default_factory=list)
    metadata: Dict[str, Any] = Field(default_factory=dict)

class ClassifiedTask(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    task_type: TaskType
    name: str
    description: str
    original_block: ParsedBlock
    intent: str
    dependencies: List[str] = Field(default_factory=list)
    parameters: Dict[str, Any] = Field(default_factory=dict)
    confidence_score: float = Field(ge=0.0, le=1.0)

class GeneratedScript(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    task_id: str
    script_type: str  # 'sql', 'python', 'shell'
    filename: str
    content: str
    metadata: Dict[str, Any] = Field(default_factory=dict)

class AirflowTask(BaseModel):
    task_id: str
    operator_type: str
    parameters: Dict[str, Any]
    dependencies: List[str] = Field(default_factory=list)
    retries: int = 3
    retry_delay: int = 300  # seconds
    timeout: int = 3600  # seconds

class AirflowDAG(BaseModel):
    dag_id: str
    description: str
    schedule_interval: Optional[str] = None
    start_date: str
    tasks: List[AirflowTask]
    default_args: Dict[str, Any] = Field(default_factory=dict)
    tags: List[str] = Field(default_factory=list)

class ProcessingRequest(BaseModel):
    script: BTEQScript
    options: Dict[str, Any] = Field(default_factory=dict)

class ProcessingResult(BaseModel):
    request_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    script_id: str
    status: ProcessingStatus
    parsed_blocks: List[ParsedBlock] = Field(default_factory=list)
    classified_tasks: List[ClassifiedTask] = Field(default_factory=list)
    generated_scripts: List[GeneratedScript] = Field(default_factory=list)
    dag: Optional[AirflowDAG] = None
    audit_trail: List[Dict[str, Any]] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=datetime.now)
    updated_at: datetime = Field(default_factory=datetime.now)

class LogEntry(BaseModel):
    timestamp: datetime = Field(default_factory=datetime.now)
    level: str
    agent: str
    step: str
    message: str
    data: Optional[Dict[str, Any]] = None
    request_id: str
