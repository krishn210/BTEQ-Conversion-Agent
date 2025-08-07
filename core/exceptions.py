class BTEQTranslatorException(Exception):
    """Base exception for BTEQ Translator"""
    pass

class ParsingException(BTEQTranslatorException):
    """Exception raised during BTEQ parsing"""
    pass

class ClassificationException(BTEQTranslatorException):
    """Exception raised during task classification"""
    pass

class GenerationException(BTEQTranslatorException):
    """Exception raised during script generation"""
    pass

class BedrockException(BTEQTranslatorException):
    """Exception raised during Bedrock API calls"""
    pass