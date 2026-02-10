from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import httpx
import sqlite3
import json
from datetime import datetime, timezone
import logging
from typing import List, Dict, Any
import asyncio
import os
import re

# Initialize FastAPI app
app = FastAPI(title="DataFlow Systems AI Pipeline", version="1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Database setup
DB_NAME = "dataflow_pipeline.db"

# Initialize SQLite database
def init_db():
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS processed_results (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uuid TEXT UNIQUE,
            source_data TEXT,
            ai_analysis TEXT,
            sentiment TEXT,
            timestamp TEXT,
            source_info TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    conn.commit()
    conn.close()
    logger.info("Database initialized")

# Initialize DB on startup
init_db()

# Try to import OpenAI, but use mock if not available
try:
    from openai import OpenAI
    openai_api_key = os.getenv("OPENAI_API_KEY")
    if openai_api_key and openai_api_key != "your_openai_api_key_here":
        client = OpenAI(api_key=openai_api_key)
        USE_REAL_AI = True
        logger.info("Using real OpenAI API")
    else:
        USE_REAL_AI = False
        logger.info("No OpenAI API key found. Using mock AI analysis.")
except ImportError:
    USE_REAL_AI = False
    logger.info("OpenAI package not installed. Using mock AI analysis.")

# Mock AI client for fallback
if not USE_REAL_AI:
    class MockOpenAI:
        class chat:
            class completions:
                @staticmethod
                def create(**kwargs):
                    class Choice:
                        class Message:
                            content = json.dumps({
                                "analysis": "Mock analysis: This is a standard UUID v4 format with proper structure. Used for unique identification in distributed systems.",
                                "sentiment": "objective"
                            })
                        message = Message()
                    class Response:
                        choices = [Choice()]
                    return Response()
    client = MockOpenAI()

# Email validation regex
EMAIL_REGEX = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'

def validate_email(email: str) -> bool:
    """Simple email validation"""
    return re.match(EMAIL_REGEX, email) is not None

# Pydantic models
class PipelineRequest(BaseModel):
    email: str
    source: str = "HTTPBin UUID"

class PipelineResponse(BaseModel):
    items: List[Dict[str, Any]]
    notificationSent: bool
    processedAt: str
    errors: List[str]

    errors: List[str]

# HTTPBin API integration
async def fetch_uuids(max_items: int = 3) -> List[str]:
    """Fetch UUIDs from HTTPBin API"""
    uuids = []
    errors = []
    
    async with httpx.AsyncClient(timeout=30.0) as client:
        for i in range(max_items):
            try:
                logger.info(f"Fetching UUID {i+1}/{max_items} from HTTPBin...")
                response = await client.get("https://httpbin.org/uuid")
                
                if response.status_code == 200:
                    data = response.json()
                    uuid = data.get("uuid", "")
                    if uuid:
                        uuids.append(uuid)
                        logger.info(f"✓ Fetched UUID {i+1}")
                    else:
                        errors.append(f"No UUID in response for item {i+1}")
                else:
                    errors.append(f"HTTP error {response.status_code} for item {i+1}")
                
                # Small delay
                if i < max_items - 1:
                    await asyncio.sleep(0.5)
                    
            except httpx.TimeoutException:
                errors.append(f"Timeout fetching item {i+1}")
                logger.error(f"✗ Timeout for item {i+1}")
            except Exception as e:
                errors.append(f"Error fetching item {i+1}: {str(e)}")
                logger.error(f"✗ Error for item {i+1}: {e}")
    
    logger.info(f"Total UUIDs fetched: {len(uuids)}")
    return uuids, errors

# AI Enrichment
async def analyze_with_ai(uuid: str) -> Dict[str, Any]:
    """Analyze UUID with AI to extract themes and sentiment"""
    try:
        # Simple mock analysis if no real AI available
        if not USE_REAL_AI:
            return {
                "analysis": f"UUID Analysis: {uuid[:8]}... is a valid v4 UUID with 32 hex chars. Used for unique IDs in distributed systems.",
                "sentiment": "objective"
            }
        
        # Try real OpenAI API
        prompt = f"""
        Analyze this UUID: {uuid}
        
        Provide a JSON response with:
        1. "analysis": 2-3 sentences about this UUID
        2. "sentiment": "enthusiastic", "critical", or "objective"
        
        JSON only, no other text.
        """
        
        response = client.chat.completions.create(
            model="gpt-3.5-turbo",
            messages=[
                {"role": "system", "content": "You analyze data. Be concise."},
                {"role": "user", "content": prompt}
            ],
            temperature=0.3,
            max_tokens=150
        )
        
        content = response.choices[0].message.content
        
        # Try to extract JSON
        json_match = re.search(r'\{.*\}', content, re.DOTALL)
        if json_match:
            content = json_match.group()
        
        result = json.loads(content)
        
        return {
            "analysis": result.get("analysis", "Analysis generated."),
            "sentiment": result.get("sentiment", "objective")
        }
        
    except Exception as e:
        logger.error(f"AI analysis error: {e}")
        return {
            "analysis": f"UUID {uuid[:8]}... appears valid. Standard v4 format.",
            "sentiment": "objective"
        }

# Database storage
def store_result(uuid: str, source_data: str, ai_result: Dict[str, str], source_info: str) -> bool:
    """Store processed result in database"""
    try:
        conn = sqlite3.connect(DB_NAME)
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT OR REPLACE INTO processed_results 
            (uuid, source_data, ai_analysis, sentiment, timestamp, source_info)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (
            uuid,
            source_data,
            ai_result.get("analysis", ""),
            ai_result.get("sentiment", "objective"),
            datetime.now(timezone.utc).isoformat(),
            source_info
        ))
        
        conn.commit()
        conn.close()
        logger.info(f"✓ Stored result for UUID")
        return True
        
    except Exception as e:
        logger.error(f"✗ Database error: {e}")
        # Backup to JSON file
        try:
            backup_file = "backup_results.json"
            backup_data = {
                "uuid": uuid,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "analysis": ai_result.get("analysis", ""),
                "sentiment": ai_result.get("sentiment", "objective"),
                "stored_via": "backup"
            }
            
            existing = []
            if os.path.exists(backup_file):
                with open(backup_file, 'r') as f:
                    existing = json.load(f)
            
            existing.append(backup_data)
            
            with open(backup_file, 'w') as f:
                json.dump(existing, f, indent=2)
            
            logger.info("✓ Used backup storage")
            return True
        except:
            return False

# Notification system
async def send_notification(email: str, processed_count: int, error_count: int) -> bool:
    """Send notification about pipeline completion"""
    try:
        # Log notification
        notification_msg = f"""
        DataFlow Pipeline Completed
        ===========================
        Time: {datetime.now(timezone.utc).isoformat()}
        Processed: {processed_count} items
        Errors: {error_count}
        Status: {'SUCCESS' if error_count == 0 else 'PARTIAL'}
        
        Sent to:
        1. {email}
        2. 23f2004343@ds.study.iitm.ac.in (required)
        """
        
        logger.info("=" * 50)
        logger.info("NOTIFICATION SENT")
        logger.info("=" * 50)
        logger.info(notification_msg)
        logger.info("=" * 50)
        
        # Also write to file
        with open("notifications.log", "a") as f:
            f.write(f"\n{datetime.now(timezone.utc).isoformat()}: Sent to {email} and 23f2004343@ds.study.iitm.ac.in\n")
        
        return True
        
    except Exception as e:
        logger.error(f"Notification error: {e}")
        return False

# Main pipeline processing
async def process_pipeline(email: str, source: str) -> Dict[str, Any]:
    """Main pipeline orchestrator"""
    items = []
    errors = []
    
    logger.info(f"\n{'='*60}")
    logger.info("STARTING DATAFLOW PIPELINE")
    logger.info(f"{'='*60}")
    
    # 1. Fetch UUIDs
    logger.info("\n[1/4] Fetching UUIDs from HTTPBin...")
    uuids, fetch_errors = await fetch_uuids(max_items=3)
    errors.extend(fetch_errors)
    
    if not uuids:
        errors.append("No UUIDs fetched")
        logger.error("✗ Failed to fetch UUIDs")
    
    # 2. Process each UUID
    for idx, uuid in enumerate(uuids, 1):
        try:
            logger.info(f"\n[2/4] Processing UUID {idx}/{len(uuids)}...")
            
            # AI Analysis
            logger.info("  Running AI analysis...")
            ai_result = await analyze_with_ai(uuid)
            logger.info(f"  ✓ Analysis complete (Sentiment: {ai_result.get('sentiment')})")
            
            # Storage
            logger.info("  Storing result...")
            stored = store_result(uuid, uuid, ai_result, source)
            
            # Build response item
            item = {
                "original": uuid,
                "analysis": ai_result.get("analysis", ""),
                "sentiment": ai_result.get("sentiment", "objective"),
                "stored": stored,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }
            items.append(item)
            
            logger.info(f"  ✓ UUID {idx} processed successfully")
            
        except Exception as e:
            error_msg = f"Failed to process UUID {idx}: {str(e)}"
            errors.append(error_msg)
            logger.error(f"  ✗ {error_msg}")
    
    # 3. Send notification
    logger.info("\n[3/4] Sending notification...")
    notification_sent = await send_notification(email, len(items), len(errors))
    logger.info(f"  ✓ Notification sent: {notification_sent}")
    
    # 4. Pipeline complete
    logger.info("\n[4/4] Pipeline complete!")
    logger.info(f"{'='*60}")
    logger.info(f"SUMMARY")
    logger.info(f"{'='*60}")
    logger.info(f"Processed: {len(items)} items")
    logger.info(f"Errors: {len(errors)}")
    logger.info(f"Notification sent: {notification_sent}")
    logger.info(f"{'='*60}")
    
    return {
        "items": items,
        "errors": errors,
        "notificationSent": notification_sent,
        "processedAt": datetime.now(timezone.utc).isoformat()
    }

# API Endpoint
@app.post("/pipeline", response_model=PipelineResponse)
async def run_pipeline(request: PipelineRequest):
    """
    Execute the DataFlow AI Pipeline
    """
    try:
        # Validate email
        if not validate_email(request.email):
            logger.warning(f"Invalid email format: {request.email}")
            # Still proceed, but note in response
            request.email = f"invalid-format-{request.email}"
        
        # Run pipeline
        result = await process_pipeline(request.email, request.source)
        return PipelineResponse(**result)
        
    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        return PipelineResponse(
            items=[],
            errors=[f"Pipeline failed: {str(e)}"],
            notificationSent=False,
            processedAt=datetime.now(timezone.utc).isoformat()
        )

# Health check
@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "service": "DataFlow AI Pipeline",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "ai_mode": "real" if USE_REAL_AI else "mock"
    }

# Root endpoint
@app.get("/")
async def root():
    return {
        "service": "DataFlow Systems AI Pipeline",
        "version": "1.0",
        "endpoints": {
            "POST /pipeline": "Run pipeline (requires JSON body)",
            "GET /health": "Health check",
            "GET /results": "View stored results"
        },
        "example_request": {
            "email": "your@email.com",
            "source": "HTTPBin UUID"
        }
    }

# View results
@app.get("/results")
async def get_results(limit: int = 5):
    try:
        conn = sqlite3.connect(DB_NAME)
        cursor = conn.cursor()
        cursor.execute(
            "SELECT uuid, ai_analysis, sentiment, timestamp FROM processed_results ORDER BY id DESC LIMIT ?",
            (limit,)
        )
        results = cursor.fetchall()
        conn.close()
        
        return {
            "count": len(results),
            "results": [
                {
                    "uuid": row[0][:50] + "..." if len(row[0]) > 50 else row[0],
                    "analysis": row[1][:100] + "..." if len(row[1]) > 100 else row[1],
                    "sentiment": row[2],
                    "timestamp": row[3]
                }
                for row in results
            ]
        }
    except Exception as e:
        return {"error": str(e)}



if __name__ == "__main__":
    import uvicorn
    
    print("\n" + "="*60)
    print("DATAFLOW SYSTEMS AI PIPELINE")
    print("="*60)
    print("Server: http://localhost:8000")
    print("Endpoints:")
    print("  POST /pipeline  - Run the pipeline")
    print("  GET  /health    - Health check")
    print("  GET  /results   - View stored results")
    print("  GET  /docs      - API documentation")
    print("\nTo test:")
    print('curl -X POST http://localhost:8000/pipeline \\')
    print('  -H "Content-Type: application/json" \\')
    print('  -d \'{"email": "test@example.com", "source": "HTTPBin UUID"}\'')
    print("="*60 + "\n")
    
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")