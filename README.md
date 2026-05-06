# RT-MESH — Real-Time Distributed Chat System
### Parallel & Distributed Computing | Systems Engineering Design Document

---

## 📦 Installation (Required Libraries)

```bash
pip install fastapi uvicorn[standard] websockets
```

| Library | Role |
|---|---|
| `fastapi` | ASGI async web framework — handles concurrent HTTP + WebSocket connections |
| `uvicorn[standard]` | ASGI server with libuv event loop (uvloop) for high-throughput async I/O |
| `websockets` | Used by the load tester to simulate concurrent clients |

No other third-party packages needed. All concurrency primitives (`asyncio`, `ThreadPoolExecutor`, `asyncio.Lock`) are Python stdlib.

---

## 🚀 Running the System

```bash
# 1. Start the server
python chat_server.py

# 2. Open browser → http://localhost:8000
# 3. Open multiple tabs and join with different usernames

# 4. (Optional) Run the load tester in a separate terminal
python load_test.py
```

---

## 🏗️ System Architecture

```
Browser Clients (WebSocket)
       │  │  │  │  │          ← 5+ concurrent connections
       ▼  ▼  ▼  ▼  ▼
┌──────────────────────────────────────┐
│        FastAPI ASGI Server           │
│   (uvicorn → asyncio event loop)     │
│                                      │
│  ┌─────────────────────────────────┐ │
│  │     ConnectionManager          │ │
│  │  broadcast() → asyncio.gather  │ │  ← Parallel fan-out
│  │  (sends to ALL clients at once) │ │
│  └─────────────────────────────────┘ │
│                                      │
│  ┌───────────────┐  ┌─────────────┐  │
│  │ asyncio.Lock  │  │ThreadPool   │  │
│  │ Shared State  │  │(4 workers)  │  │  ← Sync + CPU offload
│  │ message_store │  │msg_analysis │  │
│  └───────────────┘  └─────────────┘  │
│                                      │
│  ┌─────────────────────────────────┐ │
│  │   background_worker() Task     │ │  ← Simulated task queue
│  │   (asyncio.create_task)        │ │
│  └─────────────────────────────────┘ │
└──────────────────────────────────────┘
```

---

## 🧵 Parallel & Distributed Concepts Demonstrated

### 1. Concurrent Request Handling — `asyncio` Event Loop
Each WebSocket connection runs as its own **asyncio coroutine**. When a coroutine awaits I/O (e.g., `await websocket.receive_text()`), the event loop suspends it and runs other coroutines. This is **cooperative multitasking** — thousands of clients can be handled on a single thread with no GIL bottleneck.

```python
# Each client = one independent coroutine
async def websocket_endpoint(websocket, username):
    while True:
        raw = await websocket.receive_text()  # yields → others run
        ...
```

### 2. Parallel Broadcast — `asyncio.gather()` Fan-out
When a message is sent, it's broadcast to ALL connected clients **simultaneously** (not one by one):

```python
await asyncio.gather(*[safe_send(cid, ws) for cid, ws in targets])
```
This is analogous to **parallel map** in distributed systems — each send is a concurrent I/O task.

### 3. CPU-Bound Workers — `ThreadPoolExecutor`
Message analysis is CPU-bound. Running it in the event loop would block all other clients. Instead it's offloaded to a **thread pool**:

```python
analysis = await loop.run_in_executor(thread_pool, cpu_bound_message_analysis, content)
```
The event loop is **non-blocking** — other clients continue to receive messages while analysis runs on worker threads.

### 4. Data Consistency — `asyncio.Lock`
All reads and writes to shared state (`message_store`, `active_users`) are wrapped in a lock:

```python
async with message_lock:
    message_store.append(msg)
```
This prevents **race conditions** and ensures no two coroutines modify shared data simultaneously.

### 5. Background Worker — `asyncio.create_task()`
A persistent background coroutine simulates a **distributed message broker / task queue**. It runs concurrently with all client handlers:

```python
asyncio.create_task(background_worker())  # launched at startup
```

---

## 📊 Performance Analysis & Design Justifications

| Design Decision | Justification |
|---|---|
| **asyncio over threads** | I/O-bound workloads: asyncio scales to 10k+ connections; OS threads hit context-switch overhead at ~100-1000 |
| **asyncio.gather for broadcast** | O(1) latency regardless of user count — all sends happen simultaneously instead of sequentially |
| **ThreadPoolExecutor for CPU tasks** | Prevents GIL contention from blocking the event loop; 4 workers matches typical CPU core count |
| **asyncio.Lock on shared state** | Ensures data consistency without expensive OS-level locking; lock contention is minimal for chat workload |
| **deque(maxlen=200)** | O(1) append/pop; bounded memory; thread-safe enough for asyncio single-threaded access |
| **In-memory store** | Microsecond access latency vs. database round-trips; acceptable for demo; Redis would replace in production |

---

## 🧪 Resilience Under Load

Run `load_test.py` to simulate 7 concurrent users. Observations:
- All 7 WebSocket handshakes complete in parallel (asyncio.gather)
- Server maintains message ordering via asyncio.Lock
- Background worker continues emitting system messages uninterrupted
- `/metrics` endpoint remains responsive under load (separate HTTP handler)
- No deadlocks: lock is async, never held across I/O awaits

---

## 🔄 Production Extensions (Beyond This Demo)

| Component | Demo Implementation | Production Equivalent |
|---|---|---|
| Message store | `deque` (in-memory) | Redis Pub/Sub or Kafka |
| Worker queue | `asyncio.Task` | Celery + RabbitMQ |
| Multi-node scaling | Single process | Multiple workers + Redis adapter |
| Persistence | None | PostgreSQL + SQLAlchemy async |
| Auth | Username only | JWT + OAuth2 |
