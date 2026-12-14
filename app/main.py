import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import FastAPI
from fastapi.responses import FileResponse
from pydantic import BaseModel
from app.broker import enqueue_task, get_dashboard_data, init_db, retry_dead_task
from app.config import MAX_RETRIES, WORKER_CONCURRENCY
from app.worker import worker_loop

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"

class TaskCreate(BaseModel):
    task_type: str
    payload: dict = {}
    delay_sec: int = 0

@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    workers = [asyncio.create_task(worker_loop(f"worker-{i+1}")) for i in range(WORKER_CONCURRENCY)]
    yield
    for w in workers:
        w.cancel()

app = FastAPI(title="ChronosNet Task Broker", lifespan=lifespan)

@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")

@app.get("/api/state")
async def state():
    return await get_dashboard_data()

@app.post("/api/tasks")
async def create_task(body: TaskCreate):
    tid = await enqueue_task(body.task_type, body.payload, body.delay_sec, MAX_RETRIES)
    return {"id": tid, "status": "ENQUEUED"}

@app.post("/api/tasks/{task_id}/retry")
async def requeue_task(task_id: int):
    await retry_dead_task(task_id)
    return {"status": "REQUEUED"}
