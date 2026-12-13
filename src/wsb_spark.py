"""Spark job: Arctic Shift shards -> r/wallstreetbets ticker-day attention and sentiment.

For each month in the window (processed one at a time so a Learner Lab timeout loses at
most one month), the job:
  1. reads that month's comment and submission shards from the public raw bucket,
  2. keeps r/wallstreetbets rows and writes them out as `docs`,
  3. extracts ticker mentions (cashtags, or capitalised words that are real symbols and
     not on the stoplist) and scores each mentioning document with VADER -> `mentions`,
  4. aggregates to one row per (UTC date, ticker) -> `ticker_day`, plus WSB-wide daily
     activity totals -> `day_totals`.
Months whose `ticker_day` output already exists are skipped, so re-running resumes.

Cluster:  uv run python src/wsb_spark.py --master spark://<master private IP>:7077
Local test (a few shards, output to local disk):
          uv run python src/wsb_spark.py --master 'local[2]' --months 2020-07 \
              --shards '00[0-2]' --out data/spark-test
"""
import argparse, json, os, sys, time
from pathlib import Path

from pyspark import SparkFiles
from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, str(Path(__file__).resolve().parent))
from tickers import STOP, load_symbols  # noqa: E402

RAW = "s3a://dsan6000-wsb-tb1187/arctic"
OUT = "s3a://dsan6000-tb1187/wsb-results"
WINDOW = [f"{y}-{m:02d}" for y, m in [(2020, m) for m in range(7, 13)] + [(2021, m) for m in range(1, 7)]]
RUN_LOG = Path(__file__).resolve().parents[1] / "data" / "spark_runs.jsonl"
GONE = ["[removed]", "[deleted]", ""]
VADER_ZIP = "vaderSentiment.zip"

_vader = None


def vader_compound(text):
    """VADER compound score in [-1, 1]. The package is shipped as a zip with
    SparkContext.addFile (a cluster master refuses directories), so workers need no pip
    install. VADER reads its lexicon .txt files from disk, so each Python worker unpacks
    the zip into its own temp dir (no races between workers) and imports from there."""
    global _vader
    if text is None:
        return None
    if _vader is None:
        import tempfile, zipfile
        d = tempfile.mkdtemp(prefix="vader-")
        with zipfile.ZipFile(SparkFiles.get(VADER_ZIP)) as z:
            z.extractall(d)
        sys.path.insert(0, d)
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
        _vader = SentimentIntensityAnalyzer()
    return float(_vader.polarity_scores(text[:5000])["compound"])


def session(master):
    return (SparkSession.builder.master(master).appName("wsb-ticker-sentiment")
            .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.5.0")
            .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
            # Raw bucket is public: read it anonymously. Results bucket uses the instance role.
            .config("spark.hadoop.fs.s3a.bucket.dsan6000-wsb-tb1187.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider")
            # Default executor heap is 1 GB and OOMs decompressing full-size raw shards.
            # t3.large workers offer ~6.6 GB; leave the rest for the Python (VADER) workers.
            .config("spark.executor.memory", "4g")
            .config("spark.sql.session.timeZone", "UTC")
            # Workers run system Python with no pyarrow; Spark 4 defaults Python UDFs to Arrow.
            .config("spark.sql.execution.pythonUDF.arrow.enabled", "false")
            .config("spark.sql.shuffle.partitions", "64")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .getOrCreate())


def exists(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def month_docs(spark, raw, month, shards):
    y, m = month.split("-")
    src = lambda kind: f"{raw}/{kind}/{y}/{m}/{shards}.parquet"
    wsb = F.col("subreddit") == "wallstreetbets"
    subs = (spark.read.parquet(src("submissions")).where(wsb)
            .select("id", F.lit("submission").alias("kind"), "author", "created_at", "score", "num_comments",
                    F.concat_ws(" ", "title", F.when(~F.col("selftext").isin(GONE), F.col("selftext"))).alias("text"),
                    F.col("selftext").isin(GONE[:2]).alias("body_gone")))
    coms = (spark.read.parquet(src("comments")).where(wsb)
            .select("id", F.lit("comment").alias("kind"), "author", "created_at", "score",
                    F.lit(None).cast("long").alias("num_comments"),
                    F.when(~F.col("body").isin(GONE), F.col("body")).alias("text"),
                    F.col("body").isin(GONE[:2]).alias("body_gone")))
    return (subs.unionByName(coms)
            .withColumn("date", F.to_date("created_at"))
            .withColumn("month", F.lit(month)))


def mentions(docs, symbols):
    cash = F.expr(r"regexp_extract_all(text, '\\$([A-Za-z]{1,5})\\b', 1)")
    caps = F.expr(r"regexp_extract_all(text, '\\b([A-Z]{2,5})\\b', 1)")
    hits = (docs.where(F.col("text").isNotNull())
            .select("id", F.explode(F.array_union(
                F.transform(cash, lambda t: F.concat(F.lit("$"), F.upper(t))),
                F.filter(caps, lambda t: ~t.isin(*STOP)))).alias("tok"))
            .select("id", F.regexp_replace("tok", r"^\$", "").alias("ticker"),
                    F.col("tok").startswith("$").alias("cashtag"))
            .groupBy("id", "ticker").agg(F.max("cashtag").alias("cashtag"))
            .join(F.broadcast(symbols), "ticker"))
    scored = (docs.join(hits.select("id").distinct(), "id")
              .withColumn("compound", F.udf(vader_compound, T.DoubleType())("text")))
    return hits.join(scored.select("id", "kind", "author", "date", "month", "score", "compound"), "id")


def ticker_day(m):
    return (m.groupBy("month", "date", "ticker").agg(
        F.count("*").alias("mentions"),
        F.sum((F.col("kind") == "submission").cast("int")).alias("submission_mentions"),
        F.sum((F.col("kind") == "comment").cast("int")).alias("comment_mentions"),
        F.sum(F.col("cashtag").cast("int")).alias("cashtag_mentions"),
        F.countDistinct("author").alias("authors"),
        F.avg("compound").alias("mean_compound"),
        F.sum((F.col("compound") >= 0.05).cast("int")).alias("n_positive"),
        F.sum((F.col("compound") <= -0.05).cast("int")).alias("n_negative"),
        F.sum("score").alias("sum_score")))


def day_totals(docs):
    return docs.groupBy("month", "date").agg(
        F.sum((F.col("kind") == "submission").cast("int")).alias("submissions"),
        F.sum((F.col("kind") == "comment").cast("int")).alias("comments"),
        F.sum(F.col("body_gone").cast("int")).alias("removed_or_deleted"),
        F.countDistinct("author").alias("authors"))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--master", required=True)
    ap.add_argument("--months", nargs="+", default=WINDOW)
    ap.add_argument("--shards", default="*", help="shard glob, e.g. '00[0-2]' for a quick test")
    ap.add_argument("--raw", default=RAW, help="raw shard root (default: the public S3 bucket)")
    ap.add_argument("--out", default=OUT)
    ap.add_argument("--no-docs", action="store_true", help="skip writing the filtered WSB docs table")
    a = ap.parse_args()
    out = a.out if "://" in a.out else str(Path(a.out).resolve())
    raw = a.raw if "://" in a.raw else str(Path(a.raw).resolve())

    spark = session(a.master)
    spark.sparkContext.setLogLevel("WARN")
    import shutil, tempfile, vaderSentiment
    pkg = Path(vaderSentiment.__file__).resolve().parent
    zip_path = shutil.make_archive(os.path.join(tempfile.mkdtemp(), Path(VADER_ZIP).stem), "zip",
                                   root_dir=pkg.parent, base_dir=pkg.name)
    spark.sparkContext.addFile(zip_path)
    symbols = spark.createDataFrame([(s,) for s in load_symbols()], "ticker string").cache()
    print(f"{symbols.count()} symbols; master {spark.sparkContext.master}; "
          f"{spark.sparkContext.defaultParallelism} cores; output {out}", flush=True)

    for month in a.months:
        if exists(spark, f"{out}/ticker_day/month={month}"):
            print(f"{month}: already done, skipping", flush=True)
            continue
        t0 = time.time()
        docs = month_docs(spark, raw, month, a.shards)
        if not a.no_docs:
            docs.write.mode("overwrite").partitionBy("month").parquet(f"{out}/docs")
            docs = spark.read.parquet(f"{out}/docs").where(F.col("month") == month)  # re-read: avoid rescanning raw
        else:
            docs = docs.cache()
        m = mentions(docs, symbols).cache()
        m.write.mode("overwrite").partitionBy("month").parquet(f"{out}/mentions")
        day_totals(docs).write.mode("overwrite").partitionBy("month").parquet(f"{out}/day_totals")
        ticker_day(m).write.mode("overwrite").partitionBy("month").parquet(f"{out}/ticker_day")  # written last = "done"
        r = dict(month=month, shards=a.shards, master=spark.sparkContext.master,
                 cores=spark.sparkContext.defaultParallelism, out=out, minutes=round((time.time() - t0) / 60, 2),
                 docs=spark.read.parquet(f"{out}/docs").where(F.col("month") == month).count() if not a.no_docs else docs.count(),
                 mentions=spark.read.parquet(f"{out}/mentions").where(F.col("month") == month).count(),
                 ticker_days=spark.read.parquet(f"{out}/ticker_day").where(F.col("month") == month).count())
        m.unpersist(); docs.unpersist()
        RUN_LOG.parent.mkdir(exist_ok=True)
        with open(RUN_LOG, "a") as f:
            f.write(json.dumps(r) + "\n")
        print(json.dumps(r), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
