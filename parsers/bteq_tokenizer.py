import re
from typing import List, Dict, NamedTuple, Optional
from enum import Enum

class TokenType(Enum):
    BTEQ_COMMAND = "bteq_command"
    SQL_STATEMENT = "sql_statement"
    COMMENT = "comment"
    VARIABLE = "variable"
    STRING_LITERAL = "string_literal"
    NUMBER = "number"
    OPERATOR = "operator"
    SEPARATOR = "separator"
    WHITESPACE = "whitespace"
    NEWLINE = "newline"
    EOF = "eof"

class Token(NamedTuple):
    type: TokenType
    value: str
    line: int
    column: int

class BTEQTokenizer:
    """Tokenizer for BTEQ scripts"""
    
    def __init__(self):
        self.bteq_commands = {
            r'\.LOGON': TokenType.BTEQ_COMMAND,
            r'\.LOGOFF': TokenType.BTEQ_COMMAND,
            r'\.IMPORT': TokenType.BTEQ_COMMAND,
            r'\.EXPORT': TokenType.BTEQ_COMMAND,
            r'\.IF': TokenType.BTEQ_COMMAND,
            r'\.GOTO': TokenType.BTEQ_COMMAND,
            r'\.LABEL': TokenType.BTEQ_COMMAND,
            r'\.RUN\s+FILE': TokenType.BTEQ_COMMAND,
            r'\.QUIT': TokenType.BTEQ_COMMAND,
            r'\.SET': TokenType.BTEQ_COMMAND,
            r'\.BEGIN': TokenType.BTEQ_COMMAND,
            r'\.END': TokenType.BTEQ_COMMAND,
            r'\.COMPILE': TokenType.BTEQ_COMMAND,
            r'\.OS': TokenType.BTEQ_COMMAND,
            r'\.WIDTH': TokenType.BTEQ_COMMAND,
            r'\.SESSIONS': TokenType.BTEQ_COMMAND,
            r'\.MAXERROR': TokenType.BTEQ_COMMAND,
            r'\.ERRORLEVEL': TokenType.BTEQ_COMMAND,
            r'\.REPEAT': TokenType.BTEQ_COMMAND,
            r'\.WHILE': TokenType.BTEQ_COMMAND,
            r'\.FOR': TokenType.BTEQ_COMMAND,
            r'\.REMARK': TokenType.BTEQ_COMMAND,
            r'\.REM': TokenType.BTEQ_COMMAND
        }
        
        self.token_patterns = [
            # Comments
            (r'--.*$', TokenType.COMMENT),
            (r'/\*.*?\*/', TokenType.COMMENT),
            
            # String literals
            (r"'(?:[^'\\]|\\.)*'", TokenType.STRING_LITERAL),
            (r'"(?:[^"\\]|\\.)*"', TokenType.STRING_LITERAL),
            
            # Numbers
            (r'\b\d+(?:\.\d+)?\b', TokenType.NUMBER),
            
            # Variables
            (r'\$\w+', TokenType.VARIABLE),
            (r'&\w+', TokenType.VARIABLE),
            
            # Operators
            (r'[+\-*/=<>!]+', TokenType.OPERATOR),
            
            # Separators
            (r'[,;(){}[\]]', TokenType.SEPARATOR),
            
            # Whitespace (excluding newlines)
            (r'[ \t]+', TokenType.WHITESPACE),
            
            # Newlines
            (r'\r?\n', TokenType.NEWLINE),
        ]
    
    def tokenize(self, text: str) -> List[Token]:
        """Tokenize BTEQ script into tokens"""
        tokens = []
        lines = text.split('\n')
        
        for line_num, line in enumerate(lines, 1):
            column = 1
            pos = 0
            
            while pos < len(line):
                # Check for BTEQ commands first
                matched = False
                
                # Check BTEQ commands
                for pattern, token_type in self.bteq_commands.items():
                    regex = re.compile(pattern, re.IGNORECASE)
                    match = regex.match(line, pos)
                    if match:
                        token_value = match.group(0)
                        tokens.append(Token(token_type, token_value, line_num, column))
                        pos = match.end()
                        column += len(token_value)
                        matched = True
                        break
                
                if matched:
                    continue
                
                # Check other patterns
                for pattern, token_type in self.token_patterns:
                    regex = re.compile(pattern, re.MULTILINE | re.DOTALL)
                    match = regex.match(line, pos)
                    if match:
                        token_value = match.group(0)
                        tokens.append(Token(token_type, token_value, line_num, column))
                        pos = match.end()
                        column += len(token_value)
                        matched = True
                        break
                
                if not matched:
                    # If no pattern matches, treat as SQL statement character
                    char = line[pos]
                    # Look ahead to collect SQL statement
                    sql_start = pos
                    while pos < len(line) and not self._is_bteq_command_start(line, pos):
                        pos += 1
                    
                    if pos > sql_start:
                        sql_text = line[sql_start:pos].strip()
                        if sql_text:
                            tokens.append(Token(TokenType.SQL_STATEMENT, sql_text, line_num, column))
                            column += len(sql_text)
                    else:
                        pos += 1
                        column += 1
        
        tokens.append(Token(TokenType.EOF, '', len(lines) + 1, 1))
        return tokens
    
    def _is_bteq_command_start(self, line: str, pos: int) -> bool:
        """Check if position starts a BTEQ command"""
        if pos < len(line) and line[pos] == '.':
            for pattern in self.bteq_commands.keys():
                regex = re.compile(pattern, re.IGNORECASE)
                if regex.match(line, pos):
                    return True
        return False
