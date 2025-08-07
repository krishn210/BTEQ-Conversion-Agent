from pydantic_settings import BaseSettings
from typing import Optional

class Settings(BaseSettings):
    """Application settings loaded from environment variables"""
    
    # Server settings
    HOST: str = "0.0.0.0"
    PORT: int = 8000
    DEBUG: bool = False
    
    # AWS Bedrock settings
    AWS_REGION: str = "us-east-1"
    BEDROCK_MODEL_ID: str = "anthropic.claude-3-sonnet-20240229-v1:0"
    BEDROCK_INFERENCE_PROFILE_ARN: str = "arn:aws:bedrock:us-east-1:058264125602:inference-profile/us.anthropic.claude-3-5-sonnet-20241022-v2:0"
    AWS_ACCESS_KEY_ID: Optional[str] = None
    AWS_SECRET_ACCESS_KEY: Optional[str] = None
    
    # Processing settings
    MAX_FILE_SIZE: int = 10 * 1024 * 1024  # 10MB
    TEMP_DIR: str = "./temp"
    OUTPUT_DIR: str = "./output"
    
    # Logging
    LOG_LEVEL: str = "INFO"
    LOG_FILE: str = "bteq_translator.log"
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"

# Global settings instance
settings = Settings()
