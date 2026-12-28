from .config import Settings
from .sink import connect


def check_freshness(max_age_seconds: int = 300) -> int:
    """Return 0 when the newest loaded record is recent enough, otherwise 1."""
    conn = connect(Settings().db_dsn)
    with conn.cursor() as cur:
        cur.execute("SELECT EXTRACT(EPOCH FROM (now() - max(ingested_at))) FROM transactions")
        (age,) = cur.fetchone()
    conn.close()

    if age is None:
        print("FAIL: the transactions table is empty")
        return 1
    age = float(age)
    if age > max_age_seconds:
        print(f"FAIL: newest record is {age:.0f}s old (limit {max_age_seconds}s)")
        return 1
    print(f"OK: newest record is {age:.0f}s old")
    return 0
