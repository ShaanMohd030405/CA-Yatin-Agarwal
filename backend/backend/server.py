import asyncio
from contextlib import suppress
from fastapi import FastAPI, APIRouter, Query, Depends, HTTPException
from dotenv import load_dotenv
from starlette.middleware.cors import CORSMiddleware
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ASCENDING, DESCENDING, IndexModel
import os
import logging
import requests
from pathlib import Path
from pydantic import BaseModel, Field, ConfigDict
from typing import List, Optional
import uuid
from datetime import datetime, timezone

try:
    from backend.clerk_auth import clerk_router, require_user
except ModuleNotFoundError:
    from clerk_auth import clerk_router, require_user


ROOT_DIR = Path(__file__).parent
load_dotenv(ROOT_DIR / '.env')

# MongoDB connection
mongo_url = os.environ['MONGO_URL']
client = AsyncIOMotorClient(mongo_url)
db = client[os.environ['DB_NAME']]

# One entry per collection: every field a route filters, sorts or dedupes on. Add the index in the same edit as the query.
INDEXES: dict[str, list[IndexModel]] = {
    "status_checks": [
        IndexModel([("id", ASCENDING)], name="id", unique=True),
        IndexModel([("timestamp", DESCENDING)], name="timestamp_desc"),
    ],
    "enquiries": [IndexModel([("created_at", DESCENDING)], name="created_at_desc")],
    "content": [IndexModel([("key", ASCENDING)], name="key_unique", unique=True)],
}


async def ensure_indexes() -> None:
    for collection, models in INDEXES.items():
        for model in models:  # one at a time so a bad spec skips only itself
            try:
                await db[collection].create_indexes([model])
            except Exception as exc:  # never block boot on an index; the log line names what to fix
                logging.getLogger(__name__).error("ensure_indexes(%s.%s): %s", collection, model.document["name"], exc)

# Create the main app without a prefix
app = FastAPI()

# Create a router with the /api prefix
api_router = APIRouter(prefix="/api")


# Define Models
class StatusCheck(BaseModel):
    model_config = ConfigDict(extra="ignore")  # Ignore MongoDB's _id field
    
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    client_name: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class StatusCheckCreate(BaseModel):
    client_name: str

class EnquiryCreate(BaseModel):
    name: str
    email: str
    phone: str
    service: str
    message: str
    enquiry_type: str = "consultation"

class ContentUpdate(BaseModel):
    values: dict

DEFAULT_CONTENT = {
    "phone": "+91 90448 23338",
    "address": "215/35, Subhash Marg, Lucknow, UP 226003",
    "hours": "Monday — Saturday · Closes 7:00 PM",
    "instagram": "#",
    "linkedin": "#",
}

async def admin_user(user: dict = Depends(require_user)):
    uid = user["user_id"]
    member = await db.users.find_one({"user_id": uid}, {"_id": 0})
    if not member:
        admins = {e.strip().lower() for e in os.environ.get("ADMIN_EMAIL", "").split(",") if e.strip()}
        clerk_user = requests.get(f"https://api.clerk.com/v1/users/{uid}", headers={"Authorization": f"Bearer {os.environ['CLERK_SECRET_KEY']}", "User-Agent": "ca-yatin-agarwal"}, timeout=10).json()
        verified = {e["email_address"].lower() for e in clerk_user.get("email_addresses", []) if (e.get("verification") or {}).get("status") == "verified"}
        role = "admin" if verified & admins else "member"
        await db.users.insert_one({"user_id": uid, "role": role, "env": "live" if os.environ.get("CLERK_PUBLISHABLE_KEY", "").startswith("pk_live_") else "preview"})
        member = {"user_id": uid, "role": role}
    if member.get("role") != "admin":
        raise HTTPException(status_code=403, detail="Admin access required")
    return member

# Add your routes to the router instead of directly to app
@api_router.get("/")
async def root():
    return {"message": "Hello World"}

@api_router.post("/status", response_model=StatusCheck)
async def create_status_check(input: StatusCheckCreate):
    status_dict = input.model_dump()
    status_obj = StatusCheck(**status_dict)
    
    # Convert to dict and serialize datetime to ISO string for MongoDB
    doc = status_obj.model_dump()
    doc['timestamp'] = doc['timestamp'].isoformat()
    
    _ = await db.status_checks.insert_one(doc)
    return status_obj

@api_router.get("/status", response_model=List[StatusCheck])
async def get_status_checks(limit: int = Query(20, ge=1, le=100)):
    # Exclude MongoDB's _id field from the query results
    status_checks = await db.status_checks.find({}, {"_id": 0}).sort("timestamp", -1).limit(limit).to_list(limit)
    
    # Convert ISO string timestamps back to datetime objects
    for check in status_checks:
        if isinstance(check['timestamp'], str):
            check['timestamp'] = datetime.fromisoformat(check['timestamp'])
    
    return status_checks

@api_router.get("/content")
async def get_content():
    saved = await db.content.find({}, {"_id": 0}).to_list(100)
    values = DEFAULT_CONTENT.copy()
    for item in saved:
        values[item["key"]] = item.get("value", "")
    return values

@api_router.put("/content")
async def update_content(payload: ContentUpdate, _: dict = Depends(admin_user)):
    for key, value in payload.values.items():
        if key in DEFAULT_CONTENT and isinstance(value, str):
            await db.content.update_one({"key": key}, {"$set": {"key": key, "value": value}}, upsert=True)
    return await get_content()

@api_router.post("/enquiries")
async def create_enquiry(payload: EnquiryCreate):
    doc = payload.model_dump()
    doc.update({"id": str(uuid.uuid4()), "created_at": datetime.now(timezone.utc).isoformat(), "status": "new"})
    await db.enquiries.insert_one(doc)
    return {"ok": True, "id": doc["id"]}

@api_router.get("/enquiries")
async def list_enquiries(_: dict = Depends(admin_user), limit: int = Query(100, ge=1, le=200)):
    return await db.enquiries.find({}, {"_id": 0}).sort("created_at", -1).limit(limit).to_list(limit)

@api_router.patch("/enquiries/{enquiry_id}")
async def update_enquiry(enquiry_id: str, status: str = Query(..., pattern="^(new|read|archived)$"), _: dict = Depends(admin_user)):
    result = await db.enquiries.update_one({"id": enquiry_id}, {"$set": {"status": status}})
    if not result.matched_count:
        raise HTTPException(status_code=404, detail="Enquiry not found")
    return {"ok": True}

@api_router.get("/me")
async def me(user: dict = Depends(require_user)):
    member = await db.users.find_one({"user_id": user["user_id"]}, {"_id": 0})
    return {"user_id": user["user_id"], "role": member.get("role", "member") if member else "member"}

# Include the router in the main app
app.include_router(api_router)
app.include_router(clerk_router)

app.add_middleware(
    CORSMiddleware,
    allow_credentials=True,
    allow_origins=os.environ.get('CORS_ORIGINS', '*').split(','),
    allow_methods=["*"],
    allow_headers=["*"],
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

@app.on_event("startup")
async def start_index_build():
    app.state.index_task = asyncio.create_task(ensure_indexes())  # background: a big index build must not block boot

@app.on_event("shutdown")
async def shutdown_db_client():
    app.state.index_task.cancel()  # stop a build still running before its client closes
    with suppress(asyncio.CancelledError):
        await app.state.index_task
    client.close()
