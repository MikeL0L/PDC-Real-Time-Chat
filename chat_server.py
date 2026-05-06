"""
Real-Time Multi-User Chat System
=================================
Parallel & Distributed Computing Demonstration

Architecture:
- FastAPI (async ASGI framework) handles concurrent HTTP + WebSocket connections
- asyncio event loop = single-threaded cooperative concurrency (no GIL bottleneck for I/O)
- ThreadPoolExecutor for CPU-bound background tasks (simulates worker thread pool)
- asyncio.Lock for shared-state data consistency/synchronization
- In-memory message store with broadcast fan-out pattern
- Background worker coroutine simulates distributed task queue
"""

import asyncio
import json
import time
import uuid
import random
from datetime import datetime
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware

# ─────────────────────────────────────────────
# SHARED STATE  (in-memory, thread-safe via asyncio.Lock)
# ─────────────────────────────────────────────
message_store: deque = deque(maxlen=200)        # rolling message history
active_users: Dict[str, str] = {}              # {conn_id: username}
connection_registry: Dict[str, WebSocket] = {} # {conn_id: websocket}
message_lock = asyncio.Lock()                  # synchronization primitive

# Metrics for performance analysis
server_metrics = {
    "total_messages": 0,
    "total_connections": 0,
    "peak_concurrent_users": 0,
    "server_start": time.time(),
}

# Thread pool for CPU-bound background tasks
thread_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="worker")

app = FastAPI(title="RT-Chat Distributed System")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


# ─────────────────────────────────────────────
# CONCURRENT REQUEST HANDLER (Connection Manager)
# Demonstrates: fan-out broadcast pattern, O(n) parallel sends via asyncio.gather
# ─────────────────────────────────────────────
class ConnectionManager:
    """
    Manages all live WebSocket connections.
    broadcast() uses asyncio.gather() to send to ALL clients IN PARALLEL —
    not sequentially — demonstrating true concurrent I/O dispatch.
    """

    async def connect(self, websocket: WebSocket, conn_id: str, username: str):
        await websocket.accept()
        async with message_lock:                     # SYNCHRONIZATION
            connection_registry[conn_id] = websocket
            active_users[conn_id] = username
            server_metrics["total_connections"] += 1
            peak = len(active_users)
            if peak > server_metrics["peak_concurrent_users"]:
                server_metrics["peak_concurrent_users"] = peak

    async def disconnect(self, conn_id: str):
        async with message_lock:                     # SYNCHRONIZATION
            connection_registry.pop(conn_id, None)
            active_users.pop(conn_id, None)

    async def broadcast(self, payload: dict):
        """Fan-out: send to all connections CONCURRENTLY using asyncio.gather."""
        async with message_lock:
            targets = list(connection_registry.items())

        if not targets:
            return

        # asyncio.gather dispatches all sends simultaneously (parallel I/O)
        async def safe_send(conn_id: str, ws: WebSocket):
            try:
                await ws.send_text(json.dumps(payload))
            except Exception:
                await self.disconnect(conn_id)

        await asyncio.gather(*[safe_send(cid, ws) for cid, ws in targets])

    async def send_to(self, conn_id: str, payload: dict):
        ws = connection_registry.get(conn_id)
        if ws:
            try:
                await ws.send_text(json.dumps(payload))
            except Exception:
                await self.disconnect(conn_id)


manager = ConnectionManager()


# ─────────────────────────────────────────────
# BACKGROUND WORKER  (simulates distributed task queue)
# Demonstrates: background coroutine running concurrently with request handlers
# ─────────────────────────────────────────────
async def background_worker():
    """
    Simulates a distributed background worker / message broker.
    Runs as a separate asyncio task alongside all WebSocket handlers —
    demonstrating cooperative multitasking without blocking the event loop.
    """
    worker_messages = [
        "📡 System: Load balancer health check — all nodes nominal",
        "⚙️  Worker-1: Message queue flushed (0 pending tasks)",
        "🔄 Replication: In-memory store synced across 3 virtual nodes",
        "📊 Metrics: Throughput nominal, avg latency < 2ms",
        "🛡️  Watchdog: No deadlocks detected in shared state",
    ]
    idx = 0
    while True:
        await asyncio.sleep(20)  # non-blocking sleep
        msg = worker_messages[idx % len(worker_messages)]
        idx += 1
        payload = {
            "type": "system",
            "id": str(uuid.uuid4()),
            "content": msg,
            "timestamp": datetime.now().strftime("%H:%M:%S"),
            "sender": "SYSTEM",
        }
        async with message_lock:
            message_store.append(payload)
            server_metrics["total_messages"] += 1
        await manager.broadcast(payload)


# ─────────────────────────────────────────────
# CPU-BOUND TASK  (runs in thread pool, doesn't block event loop)
# Demonstrates: ThreadPoolExecutor offloading
# ─────────────────────────────────────────────
def cpu_bound_message_analysis(content: str) -> dict:
    """
    Simulates a CPU-intensive NLP/analysis task.
    Offloaded to thread pool so the asyncio event loop stays free
    to handle other WebSocket messages concurrently.
    """
    time.sleep(0.005)  # simulate processing
    words = len(content.split())
    sentiment = random.choice(["neutral", "positive", "informative"])
    return {"words": words, "sentiment": sentiment, "processed_by": "worker-thread"}


# ─────────────────────────────────────────────
# WEBSOCKET ENDPOINT  (one coroutine per connection = concurrent handling)
# ─────────────────────────────────────────────
@app.websocket("/ws/{username}")
async def websocket_endpoint(websocket: WebSocket, username: str):
    """
    Each connected client spawns its own asyncio coroutine.
    asyncio multiplexes them on a single thread — no OS thread per client.
    This scales to thousands of concurrent users (C10K pattern).
    """
    conn_id = str(uuid.uuid4())[:8]
    await manager.connect(websocket, conn_id, username)

    # Send message history to newly joined user
    async with message_lock:
        history = list(message_store)
        current_users = list(active_users.values())

    await manager.send_to(conn_id, {
        "type": "init",
        "history": history,
        "users": current_users,
        "conn_id": conn_id,
        "server_info": {
            "model": "async-event-loop + thread-pool",
            "concurrency": "asyncio.gather fan-out",
            "sync": "asyncio.Lock on shared state",
        }
    })

    # Broadcast join event
    join_msg = {
        "type": "system",
        "id": str(uuid.uuid4()),
        "content": f"🟢 {username} joined the system  [conn:{conn_id}]",
        "timestamp": datetime.now().strftime("%H:%M:%S"),
        "sender": "SYSTEM",
    }
    async with message_lock:
        message_store.append(join_msg)
    await manager.broadcast(join_msg)
    await manager.broadcast({"type": "users", "users": list(active_users.values())})

    try:
        while True:
            raw = await websocket.receive_text()      # suspends this coroutine; others run
            data = json.loads(raw)

            # Offload analysis to thread pool (non-blocking)
            loop = asyncio.get_event_loop()
            analysis = await loop.run_in_executor(
                thread_pool,
                cpu_bound_message_analysis,
                data.get("content", "")
            )

            msg = {
                "type": "message",
                "id": str(uuid.uuid4()),
                "content": data.get("content", ""),
                "sender": username,
                "conn_id": conn_id,
                "timestamp": datetime.now().strftime("%H:%M:%S"),
                "analysis": analysis,
            }

            async with message_lock:                  # SYNCHRONIZATION
                message_store.append(msg)
                server_metrics["total_messages"] += 1

            await manager.broadcast(msg)              # PARALLEL fan-out

    except WebSocketDisconnect:
        await manager.disconnect(conn_id)
        leave_msg = {
            "type": "system",
            "id": str(uuid.uuid4()),
            "content": f"🔴 {username} left  [conn:{conn_id}]",
            "timestamp": datetime.now().strftime("%H:%M:%S"),
            "sender": "SYSTEM",
        }
        async with message_lock:
            message_store.append(leave_msg)
        await manager.broadcast(leave_msg)
        await manager.broadcast({"type": "users", "users": list(active_users.values())})


# ─────────────────────────────────────────────
# REST ENDPOINTS
# ─────────────────────────────────────────────
@app.get("/metrics")
async def get_metrics():
    """Performance metrics endpoint."""
    async with message_lock:
        users = list(active_users.values())
    uptime = round(time.time() - server_metrics["server_start"], 1)
    return {
        **server_metrics,
        "current_users": len(users),
        "active_users": users,
        "messages_in_store": len(message_store),
        "uptime_seconds": uptime,
        "thread_pool_workers": thread_pool._max_workers,
        "concurrency_model": "asyncio event loop + ThreadPoolExecutor",
    }

@app.get("/health")
async def health():
    return {"status": "ok", "timestamp": datetime.now().isoformat()}


# ─────────────────────────────────────────────
# STARTUP: launch background worker as concurrent asyncio task
# ─────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    asyncio.create_task(background_worker())
    print("✅ RT-Chat server started")
    print("   Concurrency model : asyncio event loop")
    print("   Broadcast pattern : asyncio.gather (parallel fan-out)")
    print("   CPU tasks         : ThreadPoolExecutor (4 workers)")
    print("   Shared state sync : asyncio.Lock")
    print("   Background worker : asyncio.create_task")


# ─────────────────────────────────────────────
# SERVE FRONTEND
# ─────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
async def serve_frontend():
    with open("chat_frontend.html", "r") as f:
        return HTMLResponse(content=f.read())


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("chat_server:app", host="0.0.0.0", port=8000, reload=False, workers=1)
