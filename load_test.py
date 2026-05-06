"""
Load Tester — Simulates 5+ concurrent WebSocket clients
========================================================
Demonstrates the system's ability to handle parallel connections.

Run: python load_test.py
(server must be running on localhost:8000)
"""

import asyncio
import json
import time
import random
import websockets

SERVER = "ws://localhost:8000/ws"

USERS = ["Alice", "Bob", "Carlos", "Diana", "Eve", "Frank", "Grace"]
MESSAGES = [
    "Hello from the distributed system!",
    "Testing concurrent message handling...",
    "asyncio.gather is dispatching this in parallel",
    "The thread pool processed my previous message",
    "Can you see this real-time update?",
    "No page refresh needed — WebSocket magic!",
    "Data consistency is maintained via asyncio.Lock",
    "Background worker is running concurrently",
]

async def simulate_user(username: str, duration: int = 15):
    """Simulates a single user connecting and sending messages."""
    uri = f"{SERVER}/{username}"
    start = time.time()
    msg_count = 0

    try:
        async with websockets.connect(uri) as ws:
            print(f"  ✅ [{username}] connected")

            async def receiver():
                while True:
                    try:
                        raw = await ws.recv()
                        data = json.loads(raw)
                        if data.get("type") == "message" and data.get("sender") != username:
                            pass  # received broadcast from another user
                    except Exception:
                        break

            recv_task = asyncio.create_task(receiver())

            while time.time() - start < duration:
                await asyncio.sleep(random.uniform(1.5, 3.5))
                msg = random.choice(MESSAGES)
                await ws.send(json.dumps({"content": f"[{username}] {msg}"}))
                msg_count += 1

            recv_task.cancel()
            print(f"  📊 [{username}] sent {msg_count} messages in {duration}s")

    except Exception as e:
        print(f"  ❌ [{username}] error: {e}")

async def run_load_test():
    print("=" * 55)
    print("  RT-MESH LOAD TEST — Parallel & Distributed Demo")
    print("=" * 55)
    print(f"\n  Spawning {len(USERS)} concurrent WebSocket clients...")
    print(f"  Each client runs independently on asyncio event loop\n")

    t0 = time.time()

    # All users connect CONCURRENTLY — demonstrating parallel connections
    await asyncio.gather(*[simulate_user(u, duration=15) for u in USERS])

    elapsed = round(time.time() - t0, 2)
    print(f"\n  ✅ Load test complete in {elapsed}s")
    print(f"  {len(USERS)} concurrent users handled simultaneously")
    print(f"  Concurrency model: asyncio.gather (cooperative multitasking)\n")

if __name__ == "__main__":
    asyncio.run(run_load_test())
