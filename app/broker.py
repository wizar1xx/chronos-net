import json, aiosqlite
from datetime import datetime, timedelta, timezone
from app.config import DB_PATH

async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_type TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING',
                attempts INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                run_after TEXT NOT NULL,
                worker_id TEXT,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        await db.execute("CREATE INDEX IF NOT EXISTS idx_status_run ON tasks(status, run_after)")
        await db.commit()

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

async def enqueue_task(task_type: str, payload: dict, delay_sec: int = 0, max_retries: int = 3) -> int:
    now = datetime.now(timezone.utc)
    run_after = (now + timedelta(seconds=delay_sec)).isoformat()
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            """INSERT INTO tasks (task_type, payload, status, attempts, max_retries, run_after, created_at, updated_at)
               VALUES (?, ?, 'PENDING', 0, ?, ?, ?, ?)""",
            (task_type, json.dumps(payload, ensure_ascii=False), max_retries, run_after, now.isoformat(), now.isoformat())
        )
        await db.commit()
        return cursor.lastrowid

async def acquire_next_task(worker_id: str) -> dict | None:
    now = _now_iso()
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        await db.execute("BEGIN IMMEDIATE")
        cursor = await db.execute(
            """SELECT * FROM tasks WHERE status = 'PENDING' AND run_after <= ?
               ORDER BY id ASC LIMIT 1""",
            (now,)
        )
        row = await cursor.fetchone()
        if not row:
            await db.commit()
            return None
        task = dict(row)
        await db.execute(
            """UPDATE tasks SET status = 'RUNNING', worker_id = ?, attempts = attempts + 1, updated_at = ?
               WHERE id = ?""",
            (worker_id, now, task["id"])
        )
        await db.commit()
        task["attempts"] += 1
        return task

async def complete_task(task_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE tasks SET status = 'COMPLETED', updated_at = ? WHERE id = ?",
            (_now_iso(), task_id)
        )
        await db.commit()

async def fail_task(task: dict, error_msg: str) -> None:
    now = datetime.now(timezone.utc)
    if task["attempts"] >= task["max_retries"]:
        new_status = "DEAD"
        run_after = task["run_after"]
    else:
        new_status = "PENDING"
        backoff = 2 ** task["attempts"]
        run_after = (now + timedelta(seconds=backoff)).isoformat()

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """UPDATE tasks SET status = ?, run_after = ?, last_error = ?, worker_id = NULL, updated_at = ?
               WHERE id = ?""",
            (new_status, run_after, error_msg, now.isoformat(), task["id"])
        )
        await db.commit()

async def retry_dead_task(task_id: int) -> None:
    now = _now_iso()
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """UPDATE tasks SET status = 'PENDING', attempts = 0, last_error = NULL, run_after = ?, updated_at = ?
               WHERE id = ? AND status = 'DEAD'""",
            (now, now, task_id)
        )
        await db.commit()

async def get_dashboard_data() -> dict:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        stats_cur = await db.execute("SELECT status, COUNT(*) as cnt FROM tasks GROUP BY status")
        stats = {row["status"]: row["cnt"] for row in await stats_cur.fetchall()}
        tasks_cur = await db.execute("SELECT * FROM tasks ORDER BY id DESC LIMIT 25")
        tasks = [dict(row) for row in await tasks_cur.fetchall()]
        return {"stats": stats, "tasks": tasks}
