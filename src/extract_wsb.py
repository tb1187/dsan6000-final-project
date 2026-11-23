"""Pull r/wallstreetbets rows out of the Arctic Shift Hugging Face mirror.

Shards hold every subreddit in time order, so nothing can be pruned by subreddit:
each shard is scanned and only WSB rows are kept (one local parquet per shard).
"""
import json, random, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

BASE = "https://huggingface.co/datasets/open-index/arctic/resolve/main/data"
OUT = Path(__file__).resolve().parents[1] / "data"
COLS = {
    "submissions": "id, author, title, selftext, score, num_comments, created_at, url, link_flair_text",
    "comments": "id, author, body, score, created_at, link_id, parent_id",
}
# (type, year, month, number of shards listed in the mirror, block size; 1 = every shard)
JOBS = [
    ("submissions", 2020, 10, 58, 1),
    ("submissions", 2021, 1, 66, 1),
    ("comments", 2020, 10, 374, 12),
    ("comments", 2021, 2, 388, 12),
]


def pick(n, block, seed=6000):
    """Every shard, or one random shard from each consecutive block (stratified in time)."""
    rng = random.Random(seed)
    return [rng.randrange(i, min(i + block, n)) for i in range(0, n, block)]


def run(job):
    kind, y, m, shard = job
    src = f"{BASE}/{kind}/{y}/{m:02d}/{shard:03d}.parquet"
    dst = OUT / kind / f"{y}-{m:02d}" / f"{shard:03d}.parquet"
    if dst.exists():
        return None
    dst.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(5):
        try:
            con = duckdb.connect()
            con.execute("install httpfs; load httpfs; set threads=1; set memory_limit='1500MB'")
            con.execute(f"""copy (select {COLS[kind]} from read_parquet('{src}')
                            where subreddit = 'wallstreetbets')
                            to '{dst}.tmp' (format parquet, compression zstd)""")
            total = con.execute(f"select count(*) from read_parquet('{src}')").fetchall()[0][0]
            kept = con.execute(f"select count(*) from read_parquet('{dst}.tmp')").fetchall()[0][0]
            Path(f"{dst}.tmp").rename(dst)
            return dict(kind=kind, month=f"{y}-{m:02d}", shard=shard, all_rows=total, wsb_rows=kept)
        except Exception as e:
            print("retry", src, str(e)[:100], file=sys.stderr, flush=True)
            time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"failed: {src}")


if __name__ == "__main__":
    jobs = [(k, y, m, s) for k, y, m, n, b in JOBS for s in pick(n, b)]
    OUT.mkdir(exist_ok=True)
    with ThreadPoolExecutor(3) as ex, open(OUT / "scan_log.jsonl", "a") as log:
        for i, r in enumerate(ex.map(run, jobs)):
            if r:
                log.write(json.dumps(r) + "\n"); log.flush()
            if i % 20 == 0:
                print(i, "/", len(jobs), flush=True)
    print("done", len(jobs))
