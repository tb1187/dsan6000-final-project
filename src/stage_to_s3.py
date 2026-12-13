"""Copy Arctic Shift shards for the analysis window from Hugging Face straight into S3.

Streams each file from HF to S3 (nothing is written to local disk). Shards already in
the bucket with the same size are skipped, so the script can be re-run to resume.

    uv run python src/stage_to_s3.py            # full window
    uv run python src/stage_to_s3.py --limit 1  # test with one shard
"""
import argparse, json, sys, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import boto3
import requests
from boto3.s3.transfer import TransferConfig

BUCKET = "dsan6000-wsb-tb1187"
PREFIX = "arctic"                      # s3://BUCKET/arctic/{comments,submissions}/YYYY/MM/NNN.parquet
HF = "https://huggingface.co/datasets/open-index/arctic"
MONTHS = [f"{y}/{m:02d}" for y, m in [(2020, m) for m in range(7, 13)] + [(2021, m) for m in range(1, 7)]]
LOG = Path(__file__).resolve().parents[1] / "data" / "stage_log.jsonl"
s3 = boto3.client("s3")
cfg = TransferConfig(multipart_chunksize=16 * 1024 * 1024, max_concurrency=4)


def list_shards():
    """(hf_path, size) for every shard in the window, from the HF tree API."""
    out = []
    for kind in ("comments", "submissions"):
        for ym in MONTHS:
            url = f"{HF.replace('/datasets/', '/api/datasets/')}/tree/main/data/{kind}/{ym}"
            r = requests.get(url, timeout=60); r.raise_for_status()
            out += [(x["path"], x["size"]) for x in r.json() if x["path"].endswith(".parquet")]
    return out


def existing():
    """{key: size} for everything already staged."""
    have = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIX + "/"):
        have.update({o["Key"]: o["Size"] for o in page.get("Contents", [])})
    return have


def copy(path, size):
    key = f"{PREFIX}/{path.removeprefix('data/')}"
    for attempt in range(5):
        try:
            t = time.time()
            with requests.get(f"{HF}/resolve/main/{path}", stream=True, timeout=60) as r:
                r.raise_for_status()
                r.raw.decode_content = True
                s3.upload_fileobj(r.raw, BUCKET, key, Config=cfg)
            got = s3.head_object(Bucket=BUCKET, Key=key)["ContentLength"]
            if got != size:
                raise IOError(f"size mismatch {got} != {size}")
            return dict(key=key, bytes=size, seconds=round(time.time() - t, 1))
        except Exception as e:
            print(f"retry {attempt + 1} {key}: {str(e)[:120]}", file=sys.stderr, flush=True)
            time.sleep(15 * (attempt + 1))
    return dict(key=key, error="failed after 5 attempts")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, help="only copy this many shards (for testing)")
    ap.add_argument("--workers", type=int, default=4)
    a = ap.parse_args()
    shards, have = list_shards(), existing()
    todo = [(p, n) for p, n in shards if have.get(f"{PREFIX}/{p.removeprefix('data/')}") != n]
    print(f"{len(shards)} shards, {sum(n for _, n in shards) / 1e9:.1f} GB in window; "
          f"{len(todo)} to copy ({sum(n for _, n in todo) / 1e9:.1f} GB)", flush=True)
    todo = todo[: a.limit] if a.limit else todo
    t0, done, failed = time.time(), 0, 0
    LOG.parent.mkdir(exist_ok=True)
    with ThreadPoolExecutor(a.workers) as ex, open(LOG, "a") as log:
        for f in as_completed([ex.submit(copy, p, n) for p, n in todo]):
            r = f.result(); log.write(json.dumps(r) + "\n"); log.flush()
            failed += "error" in r; done += r.get("bytes", 0)
            mins = (time.time() - t0) / 60
            print(f"{r['key']}  {done / 1e9:.1f} GB in {mins:.1f} min "
                  f"({done / 1e6 / max(mins * 60, 1):.0f} MB/s)" + ("  FAILED" if "error" in r else ""), flush=True)
    print(f"finished: {len(todo) - failed} copied, {failed} failed")
