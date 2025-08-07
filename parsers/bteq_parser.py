import re
from typing import List, Dict, Any, Optional, Tuple
from core.models import ParsedBlock, BTEQCommand
from core.exceptions import ParsingException
from parsers.bteq_tokenizer import BTEQTokenizer, Token, TokenType
from utils.logger import bteq_logger
from utils.helpers import extract_sql_from_bteq

class BTEQParser:
    """Parser for BTEQ scripts"""
    
    def __init__(self):
        self.tokenizer = BTEQTokenizer()
        self.current_token_index = 0
        self.tokens: List[Token] = []
        
        # Command patterns
        self.command_patterns = {
            r'\.LOGON\s+(.+)': self._parse_logon,
            r'\.LOGOFF': self._parse_logoff,
            r'\.IMPORT\s+(.+)': self._parse_import,
            r'\.EXPORT\s+(.+)': self._parse_export,
            r'\.IF\s+(.+)': self._parse_if,
            r'\.GOTO\s+(.+)': self._parse_goto,
            r'\.LABEL\s+(.+)': self._parse_label,
            r'\.RUN\s+FILE\s*=\s*(.+)': self._parse_run_file,
            r'\.QUIT': self._parse_quit,
            r'\.SET\s+(.+)': self._parse_set,
            r'\.BEGIN\s*(.*)': self._parse_begin,
            r'\.END\s*(.*)': self._parse_end,
            r'\.COMPILE\s+(.+)': self._parse_compile,
            r'\.OS\s+(.+)': self._parse_os,
            r'\.WIDTH\s+(.+)': self._parse_width,
            r'\.SESSIONS\s+(.+)': self._parse_sessions,
            r'\.MAXERROR\s+(.+)': self._parse_maxerror,
            r'\.ERRORLEVEL\s+(.+)': self._parse_errorlevel,
            r'\.REPEAT\s+(.+)': self._parse_repeat,
            r'\.WHILE\s+(.+)': self._parse_while,
            r'\.FOR\s+(.+)': self._parse_for,
            r'\.REMARK\s+(.+)': self._parse_remark,
            r'\.REM\s+(.+)': self._parse_remark
        }
    
    async def parse(self, script_content: str, request_id: str) -> List[ParsedBlock]:
        """Parse BTEQ script and return structured blocks"""
        try:
            bteq_logger.info("BTEQParser", "tokenization", 
                           "Starting BTEQ script tokenization", request_id=request_id)
            
            # Tokenize the script
            self.tokens = self.tokenizer.tokenize(script_content)
            self.current_token_index = 0
            
            bteq_logger.info("BTEQParser", "tokenization", 
                           f"Generated {len(self.tokens)} tokens", 
                           {"token_count": len(self.tokens)}, request_id)
            
            # Parse tokens into blocks
            blocks = await self._parse_blocks(script_content, request_id)
            
            bteq_logger.info("BTEQParser", "parsing_complete", 
                           f"Successfully parsed {len(blocks)} blocks", 
                           {"block_count": len(blocks)}, request_id)
            
            return blocks
            
        except Exception as e:
            bteq_logger.error("BTEQParser", "parsing_error", 
                            f"Failed to parse BTEQ script: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise ParsingException(f"BTEQ parsing failed: {str(e)}")
    
    async def _parse_blocks(self, content: str, request_id: str) -> List[ParsedBlock]:
        """Parse content into logical blocks"""
        blocks = []
        lines = content.split('\n')
        current_block_lines = []
        current_line_start = 1
        
        for line_num, line in enumerate(lines, 1):
            line = line.strip()
            
            # Skip empty lines
            if not line:
                continue
            
            # Check if this line starts a new BTEQ command
            if line.startswith('.'):
                # Save previous block if exists
                if current_block_lines:
                    block = await self._create_block(
                        current_block_lines, current_line_start, 
                        line_num - 1, request_id
                    )
                    if block:
                        blocks.append(block)
                
                # Start new block
                current_block_lines = [line]
                current_line_start = line_num
            else:
                # Add to current block
                if not current_block_lines:
                    # This is SQL without preceding BTEQ command
                    current_line_start = line_num
                current_block_lines.append(line)
        
        # Handle last block
        if current_block_lines:
            block = await self._create_block(
                current_block_lines, current_line_start, 
                len(lines), request_id
            )
            if block:
                blocks.append(block)
        
        return blocks
    
    async def _create_block(self, lines: List[str], line_start: int, 
                          line_end: int, request_id: str) -> Optional[ParsedBlock]:
        """Create a ParsedBlock from lines"""
        if not lines:
            return None
        
        content = '\n'.join(lines)
        first_line = lines[0].strip()
        
        # Determine command type
        command_type = None
        metadata = {}
        sql_statements = []
        dependencies = []
        
        # Check if first line is a BTEQ command
        if first_line.startswith('.'):
            for pattern, parser_func in self.command_patterns.items():
                match = re.match(pattern, first_line, re.IGNORECASE)
                if match:
                    # Extract the actual command for enum creation
                    command_text = first_line.split()[0].upper()
                    if first_line.upper().startswith('.RUN FILE'):
                        command_text = ".RUN FILE"
                    
                    try:
                        command_type = BTEQCommand(command_text)
                    except ValueError:
                        # If command not in enum, use the text as-is for logging
                        bteq_logger.warning("BTEQParser", "unknown_command", 
                                          f"Unknown BTEQ command: {command_text}", 
                                          {"command": command_text}, request_id)
                        command_type = None
                    
                    metadata = await parser_func(match, lines, request_id)
                    break
        
        # Extract SQL statements
        sql_statements = extract_sql_from_bteq(content)
        
        # Analyze dependencies (basic implementation)
        dependencies = self._extract_dependencies(content)
        
        block = ParsedBlock(
            line_start=line_start,
            line_end=line_end,
            content=content,
            command_type=command_type,
            sql_statements=sql_statements,
            dependencies=dependencies,
            metadata=metadata
        )
        
        bteq_logger.debug("BTEQParser", "block_created", 
                         f"Created block from lines {line_start}-{line_end}", 
                         {"command_type": str(command_type), "sql_count": len(sql_statements)}, 
                         request_id)
        
        return block
    
    def _extract_dependencies(self, content: str) -> List[str]:
        """Extract table/view dependencies from content"""
        dependencies = []
        
        # Simple regex patterns for common dependencies
        patterns = [
            r'FROM\s+([a-zA-Z_][a-zA-Z0-9_.]*)',
            r'JOIN\s+([a-zA-Z_][a-zA-Z0-9_.]*)',
            r'UPDATE\s+([a-zA-Z_][a-zA-Z0-9_.]*)',
            r'INSERT\s+INTO\s+([a-zA-Z_][a-zA-Z0-9_.]*)',
            r'DELETE\s+FROM\s+([a-zA-Z_][a-zA-Z0-9_.]*)'
        ]
        
        for pattern in patterns:
            matches = re.findall(pattern, content, re.IGNORECASE)
            dependencies.extend(matches)
        
        return list(set(dependencies))  # Remove duplicates
    
    # Command-specific parsers
    async def _parse_logon(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .LOGON command"""
        logon_string = match.group(1).strip()
        
        # Parse connection string (basic implementation)
        parts = logon_string.split('/')
        metadata = {
            "connection_string": logon_string,
            "database": parts[0] if parts else None
        }
        
        if len(parts) >= 2:
            user_pass = parts[1].split(',')
            metadata["username"] = user_pass[0] if user_pass else None
        
        bteq_logger.debug("BTEQParser", "logon_parsed", 
                         "Parsed LOGON command", metadata, request_id)
        return metadata
    
    async def _parse_import(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .IMPORT command"""
        import_params = match.group(1).strip()
        
        metadata = {"import_params": import_params}
        
        # Parse common import parameters
        if 'DATA' in import_params.upper():
            metadata["import_type"] = "data"
        if 'VARTEXT' in import_params.upper():
            metadata["format"] = "vartext"
        
        # Extract file path if present
        file_match = re.search(r'FILE\s*=\s*["\']?([^"\';\s]+)["\']?', import_params, re.IGNORECASE)
        if file_match:
            metadata["file_path"] = file_match.group(1)
        
        bteq_logger.debug("BTEQParser", "import_parsed", 
                         "Parsed IMPORT command", metadata, request_id)
        return metadata
    
    async def _parse_export(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .EXPORT command"""
        export_params = match.group(1).strip()
        
        metadata = {"export_params": export_params}
        
        # Parse common export parameters
        if 'DATA' in export_params.upper():
            metadata["export_type"] = "data"
        if 'REPORT' in export_params.upper():
            metadata["export_type"] = "report"
        
        # Extract file path if present
        file_match = re.search(r'FILE\s*=\s*["\']?([^"\';\s]+)["\']?', export_params, re.IGNORECASE)
        if file_match:
            metadata["file_path"] = file_match.group(1)
        
        bteq_logger.debug("BTEQParser", "export_parsed", 
                         "Parsed EXPORT command", metadata, request_id)
        return metadata
    
    async def _parse_if(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .IF command"""
        condition = match.group(1).strip()
        
        metadata = {
            "condition": condition,
            "control_flow": True
        }
        
        # Parse condition type
        if 'ERRORCODE' in condition.upper():
            metadata["condition_type"] = "errorcode"
        elif 'ACTIVITYCOUNT' in condition.upper():
            metadata["condition_type"] = "activitycount"
        
        bteq_logger.debug("BTEQParser", "if_parsed", 
                         "Parsed IF command", metadata, request_id)
        return metadata
    
    async def _parse_goto(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .GOTO command"""
        label = match.group(1).strip()
        
        metadata = {
            "target_label": label,
            "control_flow": True
        }
        
        bteq_logger.debug("BTEQParser", "goto_parsed", 
                         "Parsed GOTO command", metadata, request_id)
        return metadata
    
    async def _parse_label(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .LABEL command"""
        label_name = match.group(1).strip()
        
        metadata = {
            "label_name": label_name,
            "control_flow": True
        }
        
        bteq_logger.debug("BTEQParser", "label_parsed", 
                         "Parsed LABEL command", metadata, request_id)
        return metadata
    
    async def _parse_run_file(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .RUN FILE command"""
        file_path = match.group(1).strip().strip('"\'')
        
        metadata = {
            "file_path": file_path,
            "execution_type": "file"
        }
        
        bteq_logger.debug("BTEQParser", "run_file_parsed", 
                         "Parsed RUN FILE command", metadata, request_id)
        return metadata
    
    async def _parse_quit(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .QUIT command"""
        metadata = {
            "termination": True
        }
        
        bteq_logger.debug("BTEQParser", "quit_parsed", 
                         "Parsed QUIT command", metadata, request_id)
        return metadata
    
    async def _parse_set(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .SET command"""
        set_params = match.group(1).strip()
        
        metadata = {
            "set_params": set_params,
            "configuration": True
        }
        
        # Parse common SET parameters
        if '=' in set_params:
            key_value = set_params.split('=', 1)
            metadata["variable"] = key_value[0].strip()
            metadata["value"] = key_value[1].strip()
        
        bteq_logger.debug("BTEQParser", "set_parsed", 
                         "Parsed SET command", metadata, request_id)
        return metadata
    
    async def _parse_logoff(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .LOGOFF command"""
        metadata = {
            "termination": True,
            "logout": True
        }
        
        bteq_logger.debug("BTEQParser", "logoff_parsed", 
                         "Parsed LOGOFF command", metadata, request_id)
        return metadata
    
    async def _parse_begin(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .BEGIN command"""
        begin_params = match.group(1).strip() if match.group(1) else ""
        
        metadata = {
            "transaction": True,
            "begin_type": "transaction",
            "parameters": begin_params
        }
        
        bteq_logger.debug("BTEQParser", "begin_parsed", 
                         "Parsed BEGIN command", metadata, request_id)
        return metadata
    
    async def _parse_end(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .END command"""
        end_params = match.group(1).strip() if match.group(1) else ""
        
        metadata = {
            "transaction": True,
            "end_type": "transaction",
            "parameters": end_params
        }
        
        bteq_logger.debug("BTEQParser", "end_parsed", 
                         "Parsed END command", metadata, request_id)
        return metadata
    
    async def _parse_compile(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .COMPILE command"""
        compile_params = match.group(1).strip()
        
        metadata = {
            "compile_params": compile_params,
            "compilation": True
        }
        
        # Extract file if present
        file_match = re.search(r'FILE\s*=\s*["\']?([^"\';\s]+)["\']?', compile_params, re.IGNORECASE)
        if file_match:
            metadata["file_path"] = file_match.group(1)
        
        bteq_logger.debug("BTEQParser", "compile_parsed", 
                         "Parsed COMPILE command", metadata, request_id)
        return metadata
    
    async def _parse_os(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .OS command"""
        os_command = match.group(1).strip()
        
        metadata = {
            "os_command": os_command,
            "system_operation": True
        }
        
        bteq_logger.debug("BTEQParser", "os_parsed", 
                         "Parsed OS command", metadata, request_id)
        return metadata
    
    async def _parse_width(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .WIDTH command"""
        width_params = match.group(1).strip()
        
        metadata = {
            "width_params": width_params,
            "output_formatting": True
        }
        
        bteq_logger.debug("BTEQParser", "width_parsed", 
                         "Parsed WIDTH command", metadata, request_id)
        return metadata
    
    async def _parse_sessions(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .SESSIONS command"""
        session_params = match.group(1).strip()
        
        metadata = {
            "session_params": session_params,
            "session_management": True
        }
        
        bteq_logger.debug("BTEQParser", "sessions_parsed", 
                         "Parsed SESSIONS command", metadata, request_id)
        return metadata
    
    async def _parse_maxerror(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .MAXERROR command"""
        maxerror_value = match.group(1).strip()
        
        metadata = {
            "maxerror_value": maxerror_value,
            "error_handling": True
        }
        
        bteq_logger.debug("BTEQParser", "maxerror_parsed", 
                         "Parsed MAXERROR command", metadata, request_id)
        return metadata
    
    async def _parse_errorlevel(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .ERRORLEVEL command"""
        errorlevel_value = match.group(1).strip()
        
        metadata = {
            "errorlevel_value": errorlevel_value,
            "error_handling": True
        }
        
        bteq_logger.debug("BTEQParser", "errorlevel_parsed", 
                         "Parsed ERRORLEVEL command", metadata, request_id)
        return metadata
    
    async def _parse_repeat(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .REPEAT command"""
        repeat_params = match.group(1).strip()
        
        metadata = {
            "repeat_params": repeat_params,
            "loop_control": True,
            "control_flow": True
        }
        
        bteq_logger.debug("BTEQParser", "repeat_parsed", 
                         "Parsed REPEAT command", metadata, request_id)
        return metadata
    
    async def _parse_while(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .WHILE command"""
        while_condition = match.group(1).strip()
        
        metadata = {
            "while_condition": while_condition,
            "loop_control": True,
            "control_flow": True
        }
        
        bteq_logger.debug("BTEQParser", "while_parsed", 
                         "Parsed WHILE command", metadata, request_id)
        return metadata
    
    async def _parse_for(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .FOR command"""
        for_params = match.group(1).strip()
        
        metadata = {
            "for_params": for_params,
            "loop_control": True,
            "control_flow": True
        }
        
        bteq_logger.debug("BTEQParser", "for_parsed", 
                         "Parsed FOR command", metadata, request_id)
        return metadata
    
    async def _parse_remark(self, match, lines: List[str], request_id: str) -> Dict[str, Any]:
        """Parse .REMARK/.REM command"""
        remark_text = match.group(1).strip()
        
        metadata = {
            "remark_text": remark_text,
            "comment": True
        }
        
        bteq_logger.debug("BTEQParser", "remark_parsed", 
                         "Parsed REMARK command", metadata, request_id)
        return metadata