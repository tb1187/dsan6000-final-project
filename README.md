# r/wallstreetbets attention, sentiment and equity returns

DSAN 6000 final project. Source data: the [Arctic Shift Reddit archive](https://huggingface.co/datasets/open-index/arctic)
(Hugging Face mirror), restricted to July 2020 – June 2021.

## Pipeline

| Step | Script | Output |
|---|---|---|
| EDA sample (single machine, DuckDB) | `src/extract_wsb.py`, `src/eda.py` | `data/` (not committed), `figures/eda.png` |
| Stage raw shards in S3 | `src/stage_to_s3.py` | `s3://dsan6000-wsb-tb1187/arctic/{comments,submissions}/YYYY/MM/NNN.parquet` (public-read, ~225 GB) |
| Spark job | `src/wsb_spark.py` | `s3://dsan6000-tb1187/wsb-results/{docs,mentions,ticker_day,day_totals}/month=YYYY-MM/` |

Ticker matching rules (symbol list, stoplist, delisted additions) live in `src/tickers.py`.
`data/nasdaqtraded.txt` comes from <https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt>.

The Spark job processes one month at a time and skips months already written, so if the
Learner Lab session (3h40m) ends mid-run, just restart the cluster and rerun the same command.

## Running the Spark job on a cluster

Same setup as HW7. The master is the main instance (`tb1187-dsan6k-30GB`), which also runs the driver.

**1. Launch workers** (EC2 → Launch instances), with these settings:

- **AMI:** `ami-0b6d9d3d33ba97d99` (Ubuntu 26.04, the same as the master). It needs Python 3.14 to match the driver.
- **Instance type:** t3.large. Use 3–4 workers.
- **Storage:** 20 GB root volume. The 8 GB default fills up, because every executor launch copies the 686 MB AWS SDK jar to disk.
- **Security group:** `launch-wizard-1`, which allows all traffic within the group.
- **IAM instance profile:** `LabInstanceProfile` (under Advanced details). Executors need it to write results to S3.

**2. On each worker**

```bash
sudo apt-get update && sudo apt-get install -y openjdk-21-jre-headless
wget https://archive.apache.org/dist/spark/spark-4.3.0/spark-4.3.0-bin-hadoop3.tgz
tar xzf spark-4.3.0-bin-hadoop3.tgz
```

**3. Start the cluster.** This step must be repeated every lab session.

```bash
# master (this instance)
~/spark-4.3.0-bin-hadoop3/sbin/start-master.sh -h <master private IP>
# each worker
~/spark-4.3.0-bin-hadoop3/sbin/start-worker.sh spark://<master private IP>:7077
```

Check that the workers appear in the master UI on port 8080.

**4. Run the job.** Run it from the master with `nohup`, so it survives a disconnect.

```bash
cd ~/dsan6000/final-project/dsan6000-final-project
nohup uv run python src/wsb_spark.py --master spark://<master private IP>:7077 > data/spark_run.log 2>&1 &
```

Per-month timings and row counts are appended to `data/spark_runs.jsonl`. Watch progress on port 4040.

**Local test:** run on a few shards, writing output to local disk:

```bash
uv run python src/wsb_spark.py --master 'local[2]' --months 2020-07 --shards '00[0-2]' --out data/spark-test
```
