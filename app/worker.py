import asyncio, json, random
from app.broker import acquire_next_task, complete_task, fail_task
from app.config import POLL_INTERVAL_SEC

async def _execute_job(task: dict) -> None:
    payload = json.loads(task["payload"])
    t_type = task["task_type"]
    await asyncio.sleep(random.uniform(0.8, 2.0))

    if t_type == "flaky_webhook" and random.random() < 0.75:
        raise ConnectionError("Remote server returned 502 Bad Gateway")
    if t_type == "broken_payment":
        raise ValueError("Invalid merchant signature (Fatal)")
    if payload.get("force_fail"):
        raise RuntimeError("Simulated critical exception")

async def worker_loop(worker_id: str) -> None:
    print(f"[WORKER] {worker_id} запущен и ждет задачи")
    while True:
        task = await acquire_next_task(worker_id)
        if not task:
            await asyncio.sleep(POLL_INTERVAL_SEC)
            continue
        try:
            await _execute_job(task)
            await complete_task(task["id"])
        except Exception as exc:
            await fail_task(task, f"{exc.__class__.__name__}: {exc}")
