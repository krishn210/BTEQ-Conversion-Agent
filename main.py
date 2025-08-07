from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
import uvicorn
import os

from api.routes import router
from api.websocket import websocket_endpoint
from config.settings import settings
from config.logging_config import setup_logging
from utils.logger import bteq_logger

# Setup logging
setup_logging(settings.LOG_LEVEL, settings.LOG_FILE)

# Create FastAPI app
app = FastAPI(
    title="BTEQ-to-Airflow Translator",
    description="AI-powered translation of Teradata BTEQ scripts to Apache Airflow DAGs",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include API routes
app.include_router(router, prefix="/api/v1", tags=["BTEQ Translation"])

# WebSocket endpoint for real-time logging
@app.websocket("/ws/logs")
async def websocket_logs(websocket: WebSocket):
    await websocket_endpoint(websocket)

# Health check endpoint
@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "service": "BTEQ-to-Airflow Translator",
        "version": "1.0.0"
    }

# Root endpoint with basic info
@app.get("/")
async def root():
    return HTMLResponse(content="""
    <html>
        <head>
            <title>BTEQ-to-Airflow Translator</title>
            <style>
                body { font-family: Arial, sans-serif; margin: 40px; }
                .header { color: #2c3e50; border-bottom: 2px solid #3498db; padding-bottom: 10px; }
                .section { margin: 20px 0; }
                .endpoint { background: #f8f9fa; padding: 10px; border-left: 4px solid #3498db; margin: 10px 0; }
                .method { color: #27ae60; font-weight: bold; }
                .path { color: #e74c3c; font-family: monospace; }
            </style>
        </head>
        <body>
            <h1 class="header">🔄 BTEQ-to-Airflow Translator</h1>
            
            <div class="section">
                <h2>🎯 Service Overview</h2>
                <p>This service automatically converts Teradata BTEQ scripts into Apache Airflow DAGs using AI-powered analysis and human-in-the-loop validation.</p>
            </div>
            
            <div class="section">
                <h2>🚀 Key Features</h2>
                <ul>
                    <li><strong>Intelligent Parsing:</strong> Tokenizes and analyzes BTEQ syntax</li>
                    <li><strong>AI Classification:</strong> Uses AWS Bedrock to classify task intents</li>
                    <li><strong>Multi-format Generation:</strong> Creates SQL, Python, and Shell scripts</li>
                    <li><strong>Human Validation:</strong> Requires approval before deployment</li>
                    <li><strong>Complete DAG Generation:</strong> Produces production-ready Airflow DAGs</li>
                    <li><strong>Audit Trail:</strong> Full traceability of conversion process</li>
                </ul>
            </div>
            
            <div class="section">
                <h2>📡 API Endpoints</h2>
                
                <div class="endpoint">
                    <span class="method">POST</span> <span class="path">/api/v1/upload-script</span><br>
                    Upload a BTEQ script for conversion
                </div>
                
                <div class="endpoint">
                    <span class="method">GET</span> <span class="path">/api/v1/processing-status/{request_id}</span><br>
                    Check processing status and progress
                </div>
                
                <div class="endpoint">
                    <span class="method">GET</span> <span class="path">/api/v1/processing-result/{request_id}</span><br>
                    Get complete processing results
                </div>
                
                <div class="endpoint">
                    <span class="method">POST</span> <span class="path">/api/v1/approve-task/{request_id}/{task_id}</span><br>
                    Approve a classified task with optional feedback
                </div>
                
                <div class="endpoint">
                    <span class="method">POST</span> <span class="path">/api/v1/generate-scripts/{request_id}</span><br>
                    Generate scripts for approved tasks
                </div>
                
                <div class="endpoint">
                    <span class="method">POST</span> <span class="path">/api/v1/generate-dag/{request_id}</span><br>
                    Generate final Airflow DAG
                </div>
                
                <div class="endpoint">
                    <span class="method">GET</span> <span class="path">/api/v1/download-output/{request_id}</span><br>
                    Download generated files as ZIP
                </div>
                
                <div class="endpoint">
                    <span class="method">GET</span> <span class="path">/api/v1/logs/{request_id}</span><br>
                    Get processing logs for debugging
                </div>
            </div>
            
            <div class="section">
                <h2>🔌 Real-time Features</h2>
                <div class="endpoint">
                    <span class="method">WebSocket</span> <span class="path">/ws/logs</span><br>
                    Real-time log streaming for frontend integration
                </div>
            </div>
            
            <div class="section">
                <h2>📚 Documentation</h2>
                <ul>
                    <li><a href="/docs">OpenAPI Documentation (Swagger UI)</a></li>
                    <li><a href="/redoc">ReDoc Documentation</a></li>
                    <li><a href="/health">Health Check</a></li>
                </ul>
            </div>
            
            <div class="section">
                <h2>⚡ Quick Start</h2>
                <ol>
                    <li>Upload your BTEQ script via <code>POST /api/v1/upload-script</code></li>
                    <li>Monitor processing via <code>GET /api/v1/processing-status/{request_id}</code></li>
                    <li>Review and approve tasks via <code>POST /api/v1/approve-task/{request_id}/{task_id}</code></li>
                    <li>Generate scripts via <code>POST /api/v1/generate-scripts/{request_id}</code></li>
                    <li>Create DAG via <code>POST /api/v1/generate-dag/{request_id}</code></li>
                    <li>Download results via <code>GET /api/v1/download-output/{request_id}</code></li>
                </ol>
            </div>
            
            <div class="section">
                <h2>🛠️ Configuration</h2>
                <p>Configure the service using environment variables or a <code>.env</code> file:</p>
                <ul>
                    <li><code>AWS_REGION</code> - AWS region for Bedrock</li>
                    <li><code>BEDROCK_MODEL_ID</code> - Bedrock model identifier</li>
                    <li><code>LOG_LEVEL</code> - Logging level (DEBUG, INFO, WARNING, ERROR)</li>
                    <li><code>MAX_FILE_SIZE</code> - Maximum BTEQ file size</li>
                </ul>
            </div>
            
        </body>
    </html>
    """, status_code=200)

# Startup event
@app.on_event("startup")
async def startup_event():
    bteq_logger.info("Server", "startup", 
                    "BTEQ-to-Airflow Translator service starting up", 
                    {
                        "version": "1.0.0",
                        "host": settings.HOST,
                        "port": settings.PORT,
                        "debug": settings.DEBUG
                    })
    
    # Create necessary directories
    os.makedirs(settings.TEMP_DIR, exist_ok=True)
    os.makedirs(settings.OUTPUT_DIR, exist_ok=True)

# Shutdown event
@app.on_event("shutdown")
async def shutdown_event():
    bteq_logger.info("Server", "shutdown", 
                    "BTEQ-to-Airflow Translator service shutting down")

# Error handlers
@app.exception_handler(404)
async def not_found_handler(request, exc):
    return {"error": "Endpoint not found", "detail": "The requested endpoint does not exist"}

@app.exception_handler(500)
async def internal_error_handler(request, exc):
    bteq_logger.error("Server", "internal_error", f"Internal server error: {str(exc)}")
    return {"error": "Internal server error", "detail": "An unexpected error occurred"}

if __name__ == "__main__":
    # Run the server
    uvicorn.run(
        "main:app",
        host=settings.HOST,
        port=settings.PORT,
        reload=settings.DEBUG,  # Use reload instead of debug
        access_log=True,
        log_level=settings.LOG_LEVEL.lower()
    )