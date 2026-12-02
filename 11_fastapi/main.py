"""
Simple FastAPI application backed by MongoDB.

Start MongoDB first:                     docker compose up -d
Run in development mode (auto-reload):   fastapi dev main.py
Run in production mode:                  fastapi run main.py

Interactive docs: http://127.0.0.1:8000/docs
"""

import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from pymongo import AsyncMongoClient

# Log to a local file alongside the app
logging.basicConfig(
    filename="fastapi.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

# Connection settings (override with environment variables if needed)
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "ds3022")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Open one MongoDB client at startup, verify it, and close it at shutdown."""
    client = AsyncMongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        await client.admin.command("ping")
        logger.info("Connected to MongoDB at %s", MONGO_URI)
    except Exception as e:
        logger.error("MongoDB connection failed: %s", e)
        raise
    app.state.db = client[MONGO_DB]
    yield
    await client.close()
    logger.info("MongoDB connection closed")


app = FastAPI(lifespan=lifespan)


@app.get("/")
def root():
    """Zone apex: basic health check / welcome endpoint.
    Also reports which HTTP methods this path accepts."""
    return {"status": "ok", "methods": ["GET"], "name": "Neal"}
