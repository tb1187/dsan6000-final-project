"""Join WSB ticker mentions to Yahoo Finance daily prices, keyed by trading session.

Session t covers the window from the previous trading day's 4:00 pm ET close up to
day t's close. Posts made after hours, on weekends or on holidays therefore count toward
the next session the market can react in. The trading calendar is SPY's trading days
on Yahoo. Early-close days (1:00 pm) are treated as 4:00 pm closes.

Reads the Spark job's docs and mentions tables from S3 (DuckDB, on this machine) and
writes, under data/:
  prices.parquet  adjusted daily close and volume per ticker (cached; --refresh re-pulls)
  panel.parquet   one row per (session, ticker) for every ticker with at least
                  --min-mentions mentions over the window: mention counts and sentiment,
                  the session's WSB-wide activity, same-session and next-session returns
                  (raw and minus SPY), and data-quality flags.

Returns: ret = close[t] / close[t-1] - 1 spans the same window as session t's mentions
(contemporaneous); ret_next = close[t+1] / close[t] - 1 is the following session
(predictive). A day with no Yahoo price gives NaN rather than skipping ahead.

Flags: comments_missing / submissions_missing mark sessions whose window overlaps a UTC
day with zero comments / submissions in day_totals (source-data gaps, e.g. no comments
Jan 11-31 2021). On those sessions mention counts are undercounts, not zeros.
partial_window marks the first and last sessions, which the data covers only in part.

Usage:  uv run python src/prices_join.py [--min-mentions 500] [--refresh]
"""
import argparse
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import yfinance as yf

RESULTS = "s3://dsan6000-tb1187/wsb-results"
DATA = Path(__file__).resolve().parents[1] / "data"
START, END = pd.Timestamp("2020-07-01"), pd.Timestamp("2021-07-01")  # UTC span of the WSB data
PRICE_START, PRICE_END = "2020-06-22", "2021-07-12"  # margin for the first ret and last ret_next
MARKET = "SPY"
# Tickers renamed since 2021 whose history Yahoo keeps under the new symbol. Not APHA ->
# TLRY: Aphria took Tilray's symbol, so TLRY before May 2021 is the old Tilray's history.
YAHOO_ALIAS = {"FB": "META", "SQ": "XYZ", "CCIV": "LCID", "WISH": "LOGC", "NAKD": "CENN"}
# Symbols whose WSB mentions are mostly something else (under 1% written as cashtags):
# SI = "short interest", not Silvergate; LINK = Chainlink, not Interlink Electronics.
EXCLUDE = {"SI", "LINK"}


def table(name):
    return f"read_parquet('{RESULTS}/{name}/*/*.parquet', hive_partitioning=true)"


def connect():
    c = duckdb.connect()
    c.sql("SET memory_limit='4GB'; SET temp_directory='/tmp/duckdb_spill'")
    c.sql("INSTALL httpfs; LOAD httpfs; "
          "CREATE SECRET (TYPE s3, PROVIDER credential_chain, REGION 'us-east-1')")
    return c


def download(tickers):
    """Adjusted close and volume, long format, under the WSB ticker (YAHOO_ALIAS applied).
    Tickers Yahoo has no data for are absent."""
    to_wsb = {YAHOO_ALIAS.get(t, t): t for t in tickers}
    raw = yf.download(sorted(to_wsb), start=PRICE_START, end=PRICE_END, auto_adjust=True,
                      progress=False, threads=True, group_by="column")
    df = raw[["Close", "Volume"]].stack(level=1, future_stack=True).reset_index()
    df.columns = ["date", "ticker", "close", "volume"]
    df["ticker"] = df["ticker"].map(to_wsb)
    df["date"] = pd.to_datetime(df["date"]).dt.tz_localize(None).dt.normalize()
    return df.dropna(subset=["close"])


def prices_for(tickers, refresh):
    path = DATA / "prices.parquet"
    want = set(tickers) | {MARKET}
    have = pd.read_parquet(path) if path.exists() and not refresh else None
    todo = want - (set(have.ticker) if have is not None else set())
    if todo:
        print(f"downloading {len(todo)} tickers from Yahoo", flush=True)
        new = download(todo)
        have = new if have is None else pd.concat([have, new], ignore_index=True)
        have.to_parquet(path, index=False)
    return have[have.ticker.isin(want)]


def calendar(prices):
    """One row per trading session: its close and the previous close, as naive UTC."""
    days = pd.DatetimeIndex(sorted(prices.loc[prices.ticker == MARKET, "date"].unique()))
    close = (days + np.timedelta64(16, "h")).tz_localize("America/New_York").tz_convert("UTC").tz_localize(None)
    cal = pd.DataFrame({"session": days, "close_utc": close})
    cal["prev_close_utc"] = cal.close_utc.shift(1)
    return cal.dropna().reset_index(drop=True)


def gap_flags(c, cal):
    """Flag sessions whose window overlaps a UTC day with no comments / no submissions."""
    dt = c.sql(f"SELECT date, comments, submissions FROM {table('day_totals')}").df()
    dt["date"] = pd.to_datetime(dt["date"])
    out = cal[["session"]].copy()
    for col, flag in [("comments", "comments_missing"), ("submissions", "submissions_missing")]:
        gone = dt.loc[dt[col] == 0, "date"]
        out[flag] = [bool(((gone < close) & (gone + np.timedelta64(1, "D") > prev)).any())
                     for prev, close in zip(cal.prev_close_utc, cal.close_utc)]
    out["partial_window"] = (cal.prev_close_utc < START) | (cal.close_utc > END)
    return out


def sessionize(c, cal):
    """Per-(session, ticker) mention stats and per-session WSB totals, via an ASOF join of
    each document's timestamp to the first close at or after it."""
    c.register("cal", cal[["session", "close_utc"]])
    ts_type = c.sql(f"SELECT typeof(created_at) FROM {table('docs')} LIMIT 1").fetchall()[0][0]
    ts = "created_at AT TIME ZONE 'UTC'" if "TIME ZONE" in ts_type else "created_at"
    docs = f"(SELECT id, kind, author, {ts} AS ts FROM {table('docs')})"
    real = "author <> '[deleted]'"
    totals = c.sql(f"""
        SELECT s.session,
               count(*) FILTER (kind = 'submission') AS submissions,
               count(*) FILTER (kind = 'comment')    AS comments,
               count(DISTINCT author) FILTER ({real}) AS wsb_authors
        FROM {docs} d ASOF JOIN cal s ON d.ts <= s.close_utc
        GROUP BY ALL""").df()
    # Reddit numbers comments and submissions separately, so join on (id, kind).
    ment = c.sql(f"""
        WITH m AS (
            SELECT m.ticker, m.kind, m.cashtag, m.author, m.score, m.compound, d.ts
            FROM {table('mentions')} m JOIN {docs} d USING (id, kind))
        SELECT s.session, m.ticker,
               count(*)                                  AS mentions,
               count(*) FILTER (kind = 'submission')     AS submission_mentions,
               count(*) FILTER (kind = 'comment')        AS comment_mentions,
               count(*) FILTER (cashtag)                 AS cashtag_mentions,
               count(DISTINCT author) FILTER ({real})    AS authors,
               avg(compound)                             AS mean_compound,
               count(*) FILTER (compound >= 0.05)        AS n_positive,
               count(*) FILTER (compound <= -0.05)       AS n_negative,
               sum(score)                                AS sum_score
        FROM m ASOF JOIN cal s ON m.ts <= s.close_utc
        GROUP BY ALL""").df()
    for df in (totals, ment):
        df["session"] = pd.to_datetime(df["session"])
    return ment, totals


def returns(prices, cal):
    """Long (session, ticker) returns on the full calendar, so a missing day is NaN."""
    px = prices.pivot(index="date", columns="ticker", values="close").reindex(cal.session)
    vol = prices.pivot(index="date", columns="ticker", values="volume").reindex(cal.session)
    ret = px.pct_change(fill_method=None)
    nxt = ret.shift(-1)
    long = lambda w, name: w.rename_axis("session").reset_index().melt("session", var_name="ticker", value_name=name)
    out = long(px, "close")
    for w, name in [(vol, "volume"), (ret, "ret"), (nxt, "ret_next"),
                    (ret.sub(ret[MARKET], axis=0), "exret"), (nxt.sub(nxt[MARKET], axis=0), "exret_next")]:
        out[name] = long(w, name)[name].values
    mkt = pd.DataFrame({"session": cal.session.values, "mkt_ret": ret[MARKET].values, "mkt_ret_next": nxt[MARKET].values})
    return out, mkt


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--min-mentions", type=int, default=500,
                    help="keep tickers with at least this many mentions over the window")
    ap.add_argument("--refresh", action="store_true", help="re-download prices instead of using the cache")
    a = ap.parse_args()
    DATA.mkdir(exist_ok=True)

    cal = calendar(prices_for([], a.refresh))
    c = connect()
    ment, totals = sessionize(c, cal)
    flags = gap_flags(c, cal)
    in_window = flags.loc[(cal.close_utc > START) & (cal.prev_close_utc < END), "session"]

    ment = ment[ment.session.isin(in_window)]
    counts = ment.groupby("ticker")["mentions"].sum()
    universe = sorted(set(counts[counts >= a.min_mentions].index) - EXCLUDE)
    print(f"{len(universe)} tickers with >= {a.min_mentions} mentions "
          f"({counts[universe].sum() / counts.sum():.0%} of all mentions)", flush=True)

    prices = prices_for(universe, a.refresh)
    no_px = sorted(set(universe) - set(prices.ticker))
    if no_px:
        print(f"no Yahoo prices for {len(no_px)}: {' '.join(no_px)}", flush=True)
    rets, mkt = returns(prices, cal)

    grid = pd.MultiIndex.from_product([in_window, universe], names=["session", "ticker"]).to_frame(index=False)
    panel = grid.merge(ment, on=["session", "ticker"], how="left")
    zero = ["mentions", "submission_mentions", "comment_mentions", "cashtag_mentions",
            "authors", "n_positive", "n_negative", "sum_score"]
    panel[zero] = panel[zero].fillna(0).astype("int64")
    panel = (panel.merge(totals, on="session", how="left")
                  .merge(flags, on="session", how="left")
                  .merge(rets, on=["session", "ticker"], how="left")
                  .merge(mkt, on="session", how="left"))
    panel["mention_share"] = panel.mentions / (panel.submissions + panel.comments)
    panel["has_price"] = ~panel.ticker.isin(no_px)
    panel = panel.sort_values(["ticker", "session"]).reset_index(drop=True)
    panel.to_parquet(DATA / "panel.parquet", index=False)

    s = flags[flags.session.isin(in_window)]
    print(f"panel: {len(panel):,} rows = {len(in_window)} sessions x {len(universe)} tickers -> {DATA / 'panel.parquet'}")
    print(f"sessions flagged: {s.comments_missing.sum()} comments_missing, "
          f"{s.submissions_missing.sum()} submissions_missing, {s.partial_window.sum()} partial_window")


if __name__ == "__main__":
    main()
