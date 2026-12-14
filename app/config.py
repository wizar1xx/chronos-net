from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "chronos.db"

WORKER_CONCURRENCY = 3      # Количество параллельных воркеров
POLL_INTERVAL_SEC = 0.5     # Частота опроса очереди
MAX_RETRIES = 3             # Максимум попыток перед отправкой в DLQ
