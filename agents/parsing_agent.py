from typing import List
from core.models import ParsedBlock
from parsers.bteq_parser import BTEQParser
from utils.logger import bteq_logger

class ParsingAgent:
    """Agent responsible for parsing BTEQ scripts"""
    
    def __init__(self):
        self.parser = BTEQParser()
    
    async def parse(self, script_content: str, request_id: str) -> List[ParsedBlock]:
        """Parse BTEQ script content into structured blocks"""
        
        bteq_logger.info("ParsingAgent", "parsing_start", 
                        "Starting BTEQ script parsing", 
                        {"content_length": len(script_content)}, request_id)
        
        try:
            parsed_blocks = await self.parser.parse(script_content, request_id)
            
            bteq_logger.info("ParsingAgent", "parsing_complete", 
                           f"Successfully parsed {len(parsed_blocks)} blocks", 
                           {"block_count": len(parsed_blocks)}, request_id)
            
            return parsed_blocks
            
        except Exception as e:
            bteq_logger.error("ParsingAgent", "parsing_error", 
                            f"Parsing failed: {str(e)}", 
                            {"error": str(e)}, request_id)
            raise
