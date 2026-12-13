# r/wallstreetbets attention, sentiment and equity returns

DSAN 6000 final project. Does attention on r/wallstreetbets (WSB) lead stock prices, or follow them?

Source data: the [Arctic Shift Reddit archive](https://huggingface.co/datasets/open-index/arctic)
(Hugging Face mirror), restricted to July 2020 – June 2021, joined to daily Yahoo Finance prices.

**Findings:**
- Unusual attention on WSB moves with same-day returns.
- Today's return predicts tomorrow's attention. Today's attention does not predict tomorrow's return.
- Sentiment (VADER) adds nothing.
- A weekly "WSB index" of the ten most-mentioned stocks beat SPY, but only because it held GME and AMC.

The write-up is in [`report/`](report/).

## Repository layout

| Path | Contents |
|---|---|
| `src/` | Pipeline scripts (see below) |
| `notebooks/` | `analysis.ipynb` (attention vs. returns), `wsb_index.ipynb` (index backtest) |
| `figures/` | All figures, written by the scripts and notebooks |
| `report/` | Quarto manuscript (`index.qmd`, `references.bib`). `report/figures/` holds copies of `figures/` |
| `data/` | Local data and run logs (not committed) |

## Setup

```bash
uv sync    # creates .venv from pyproject.toml / uv.lock
```

Use the `.venv` kernel to run the notebooks. The S3 steps assume an EC2 instance with `LabInstanceProfile` (AWS Academy Learner Lab).

## Pipeline

| Step | Script | Output |
|---|---|---|
| 1. EDA sample (single machine, DuckDB) | `src/extract_wsb.py`, `src/eda.py` | `data/` (not committed), `figures/eda.png` |
| 2. Stage raw shards in S3 | `src/stage_to_s3.py` | `s3://dsan6000-wsb-tb1187/arctic/{comments,submissions}/YYYY/MM/NNN.parquet` (public-read, ~225 GB) |
| 3. Spark job (cluster) | `src/wsb_spark.py` | `s3://dsan6000-tb1187/wsb-results/{docs,mentions,ticker_day,day_totals}/month=YYYY-MM/` |
| 4. Join to prices | `src/prices_join.py` | `data/prices.parquet`, `data/panel.parquet` (ticker × trading-session panel) |
| 5. Analysis | `notebooks/analysis.ipynb` | `figures/{activity,top_tickers,gme,deciles_same_day,deciles_next_day}.png` |
| 6. WSB index backtest | `notebooks/wsb_index.ipynb` | `figures/wsb_index_growth.png`, `figures/wsb_index_gme_weight.png` |
| 7. Bar chart race video | `src/bar_race.py` | `figures/bar_race.mp4` |

Steps 4–7 run on a single machine:

```bash
uv run python src/prices_join.py    # reads the Spark results from S3; Yahoo prices are cached in data/prices.parquet (--refresh to re-pull)
uv run python src/bar_race.py
```

Ticker matching rules (symbol list, stoplist, delisted additions) live in `src/tickers.py`.
`data/nasdaqtraded.txt` comes from <https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt>.

The Spark job processes one month at a time and skips months already written, so if the
Learner Lab session (3h40m) ends mid-run, just restart the cluster and rerun the same command.

**Gaps in the source data:**
- The mirror has no WSB comments for January 11–31, 2021, and no submissions for March 30–31, 2021.
- `prices_join.py` flags the affected sessions (`comments_missing`, `submissions_missing`), and the analysis excludes them.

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
The full run (12 months, 3 × t3.large, 6 cores) took about 55 minutes and kept 26.8M WSB documents and 4.4M ticker mentions.

**Local test:** run on a few shards, writing output to local disk:

```bash
uv run python src/wsb_spark.py --master 'local[2]' --months 2020-07 --shards '00[0-2]' --out data/spark-test
```

## Rendering the report

Requires [Quarto](https://quarto.org). From `report/`:

```bash
quarto preview            # local preview
quarto render             # HTML + PDF (Typst) into report/_manuscript/
quarto publish gh-pages   # publish to GitHub Pages
```

If you regenerate a figure, copy it from `figures/` into `report/figures/`.

## Use of AI 
I used Claude (Anthropic) as a coding and writing assistant to help write and debug the data staging and PySpark scripts, to draft prose that I then rewrote, and to proofread the report; I directed the analysis and checked all results and code myself.
