#!/usr/bin/env python3
import json
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Dict, Any, Optional
from datetime import datetime
import yaml
import logging

from neo4j_client import Neo4jClient
from neo4j_listener import Neo4jChangeListener, Neo4jChangeEvent

logger = logging.getLogger(__name__)

app = FastAPI(title="Neo4j Sync API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

def load_config(config_path: str = "config.yaml") -> Dict[str, Any]:
    with open(config_path, 'r', encoding='utf-8') as f:
        return yaml.safe_load(f)

config = load_config()
neo4j_client = None
neo4j_listener = None
pending_neo4j_events: List[Dict[str, Any]] = []


def on_neo4j_change(change: Neo4jChangeEvent):
    event_dict = {
        "operation": change.operation,
        "table": change.table,
        "node_id": change.node_id,
        "record_id": change.record_id,
        "data": change.data,
        "old_data": change.old_data,
        "last_modified_at": change.last_modified_at.isoformat() if change.last_modified_at else None,
        "sync_source": change.sync_source,
        "sync_version": change.sync_version,
        "timestamp": change.timestamp.isoformat() if change.timestamp else None,
    }
    pending_neo4j_events.append(event_dict)
    logger.info(f"Queued Neo4j change: {change.table} id={change.record_id}")


@app.on_event("startup")
async def startup_event():
    global neo4j_client, neo4j_listener
    neo4j_config = config["neo4j"]
    sync_config = config["sync"]
    
    neo4j_client = Neo4jClient(
        uri=neo4j_config["uri"],
        username=neo4j_config["username"],
        password=neo4j_config["password"],
        database=neo4j_config.get("database", "neo4j"),
        max_retry_attempts=sync_config["retry_attempts"],
        retry_delay_ms=sync_config["retry_delay_ms"]
    )

    neo4j_listener = Neo4jChangeListener(
        uri=neo4j_config["uri"],
        username=neo4j_config["username"],
        password=neo4j_config["password"],
        database=neo4j_config.get("database", "neo4j"),
        poll_interval=sync_config.get("poll_interval", 2000),
        on_change_callback=on_neo4j_change,
    )
    neo4j_listener.start()


@app.on_event("shutdown")
async def shutdown_event():
    if neo4j_listener:
        neo4j_listener.close()
    if neo4j_client:
        neo4j_client.close()

class ChangeEvent(BaseModel):
    operation: str
    schema: str
    table: str
    old_data: Optional[Dict[str, Any]] = None
    new_data: Optional[Dict[str, Any]] = None
    lsn: str
    timestamp: str

class BatchRequest(BaseModel):
    events: List[ChangeEvent]

@app.post("/api/write/batch")
async def write_batch(request: BatchRequest):
    if not neo4j_client:
        raise HTTPException(status_code=503, detail="Neo4j client not initialized")
    
    events = [event.dict() for event in request.events]
    success = neo4j_client.write_batch(events)
    
    if not success:
        raise HTTPException(status_code=500, detail="Failed to write batch")
    
    return {"status": "success", "count": len(events)}

@app.get("/api/status")
async def get_status():
    if not neo4j_client:
        raise HTTPException(status_code=503, detail="Neo4j client not initialized")
    
    return neo4j_client.get_sync_status()

@app.get("/api/user/{user_id}/relations")
async def get_user_relations(user_id: str):
    if not neo4j_client:
        raise HTTPException(status_code=503, detail="Neo4j client not initialized")
    
    result = neo4j_client.sync_user_relationships(user_id)
    return result

@app.post("/api/sync/full")
async def trigger_full_sync():
    if not neo4j_client:
        raise HTTPException(status_code=503, detail="Neo4j client not initialized")
    
    pg_config = config["postgresql"]
    pg_params = {
        "host": pg_config["host"],
        "port": pg_config["port"],
        "database": pg_config["database"],
        "user": pg_config["user"],
        "password": pg_config["password"]
    }
    
    success = neo4j_client.full_sync(pg_params)
    if not success:
        raise HTTPException(status_code=500, detail="Full sync failed")
    
    return {"status": "success", "message": "Full sync completed"}

@app.get("/api/health")
async def health_check():
    return {"status": "healthy", "service": "neo4j-api"}


@app.get("/api/record/{table_name}/{record_id}/state")
async def get_neo4j_record_state(table_name: str, record_id: int):
    if not neo4j_listener:
        raise HTTPException(status_code=503, detail="Neo4j listener not initialized")
    
    state = neo4j_listener.get_record_state(table_name, record_id)
    if state is None:
        raise HTTPException(status_code=404, detail="Record not found")
    
    if state.get("last_modified_at"):
        state["last_modified_at"] = state["last_modified_at"].isoformat()
    
    return state


@app.get("/api/changes/pending")
async def get_pending_changes(limit: int = 100):
    global pending_neo4j_events
    events = pending_neo4j_events[:limit]
    return {
        "count": len(events),
        "events": events
    }


@app.post("/api/changes/ack")
async def acknowledge_changes(event_ids: List[str]):
    global pending_neo4j_events
    removed = 0
    for event_id in event_ids:
        for i, event in enumerate(pending_neo4j_events):
            if event.get("node_id") == event_id or str(event.get("record_id")) == event_id:
                pending_neo4j_events.pop(i)
                removed += 1
                break
    return {"status": "success", "removed": removed}


@app.get("/api/dead-letter-queue")
async def get_dead_letter_queue():
    if not neo4j_client:
        raise HTTPException(status_code=503, detail="Neo4j client not initialized")
    return {
        "count": len(neo4j_client.get_dead_letter_queue()),
        "events": neo4j_client.get_dead_letter_queue()
    }


@app.post("/api/dead-letter-queue/replay")
async def replay_dead_letter_queue():
    if not neo4j_client:
        raise HTTPException(status_code=503, detail="Neo4j client not initialized")
    result = neo4j_client.replay_dead_letter_queue()
    return result


@app.post("/api/cleanup/orphaned-relationships")
async def cleanup_orphaned_relationships():
    if not neo4j_client:
        raise HTTPException(status_code=503, detail="Neo4j client not initialized")
    result = neo4j_client.cleanup_orphaned_relationships()
    return result


@app.post("/api/cleanup/phantom-nodes")
async def cleanup_phantom_nodes():
    if not neo4j_client:
        raise HTTPException(status_code=503, detail="Neo4j client not initialized")
    result = neo4j_client.cleanup_phantom_nodes()
    return result


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8081)
