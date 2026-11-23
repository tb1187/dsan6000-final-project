"""First-pass EDA on the extracted WSB rows: prints key numbers, writes figures/eda.png."""
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
BLUE, ORANGE, INK, MUTED, GRID = "#2a78d6", "#eb6834", "#0b0b0b", "#52514e", "#e1e0d9"
# Real symbols that are nearly always ordinary words / WSB slang in capitals.
# They still count when written as a cashtag ($ON).
STOP = """A ALL AM AN ANY ARE AS AT BE BEAT BIG BRO BUY BY CAN CASH CEO CFO DD DO EDIT EOD EVER FOR FREE
FUN GET GO GOOD HAS HE HF HOLD HOPE HUGE IF IM IN IPO IT ITM JUST LFG LIFE LINE LOVE LOW MAN ME MOON
NEW NEXT NOW OF OLD ON ONE OPEN OR OTM OUT PLAY PM POST PUMP REAL RH RUN SAFE SAVE SEE SELL SHORT SO STAY
TD TELL THE TO TRUE TV UK UP UPS USA USD USE VERY WAY WE WELL WHO WSB YOLO YOU""".split()

con = duckdb.connect()
t = pd.read_csv(ROOT / "data/nasdaqtraded.txt", sep="|", keep_default_na=False)[:-1]
syms = pd.DataFrame({"tk": sorted({s for s in t[t["Test Issue"] == "N"].Symbol if s.isalpha() and s.isupper()})})
con.register("sym", syms)
con.register("stop", pd.DataFrame({"tk": STOP}))
con.execute(f"""create table s as select id, strftime(created_at,'%Y-%m') m, created_at::date d, title, selftext
                from '{ROOT}/data/submissions/*/*.parquet'""")
con.execute(r"""create table hit as
  select distinct m, id, tk from (
    select m, id, upper(t[2:]) tk from (select m, id, unnest(regexp_extract_all(title||' '||coalesce(selftext,''), '\$[A-Za-z]{2,5}\b')) t from s)
    union all
    select m, id, t from (select m, id, unnest(regexp_extract_all(title||' '||coalesce(selftext,''), '\b[A-Z]{2,5}\b')) t from s)
    where t not in (select tk from stop)
  ) join sym using (tk)""")
tot = con.execute("select m, count(*) n from s group by 1").df().set_index("m").n
share = con.execute("select m, tk, count(*) n from hit group by 1,2").df().pivot(index="tk", columns="m", values="n").fillna(0)
any_ = con.execute("select m, count(distinct id) n from hit group by 1").df().set_index("m").n
print("posts", tot.to_dict(), "| with a ticker", (100 * any_ / tot).round(1).to_dict())
for m in share:
    print(m, (100 * share[m] / tot[m]).nlargest(12).round(1).to_dict())

daily = con.execute("select d, count(*) n from s where m='2021-01' group by 1 order by 1").df()
daily["d"] = pd.to_datetime(daily.d)
print("Jan 27-29 share of month: %.1f%%" % (100 * daily[daily.d.dt.day.between(27, 29)].n.sum() / daily.n.sum()))

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "text.color": INK,
                     "axes.labelcolor": MUTED, "xtick.color": MUTED, "ytick.color": MUTED})
fig, (a, b) = plt.subplots(1, 2, figsize=(10, 3.8), gridspec_kw={"width_ratios": [1.15, 1]})
a.bar(daily.d.dt.day, daily.n / 1e3, color=BLUE, width=0.75)
a.set_title("Daily WSB posts, January 2021 (thousands)", loc="left", fontsize=10, color=INK)
a.set_xlabel("Day of month"); a.set_xticks([1, 5, 10, 15, 20, 25, 31])
peak = daily.loc[daily.n.idxmax()]
a.annotate(f"Jan {peak.d.day}: {peak.n/1e3:.0f}k", (peak.d.day, peak.n / 1e3), xytext=(0, 4),
           textcoords="offset points", ha="center", fontsize=8.5)
a.set_ylim(0, 185); a.set_yticks(range(0, 151, 50))

pct = 100 * share / tot
top = list(dict.fromkeys(list(pct["2021-01"].nlargest(6).index) + list(pct["2020-10"].nlargest(5).index)))[:10]
p = pct.loc[top].sort_values("2021-01")
y = range(len(p))
b.hlines(y, p["2020-10"], p["2021-01"], color=GRID, lw=2, zorder=1)
b.scatter(p["2020-10"], y, color=ORANGE, s=45, zorder=2, label="Oct 2020", edgecolor="white", linewidth=1.5)
b.scatter(p["2021-01"], y, color=BLUE, s=45, zorder=3, label="Jan 2021", edgecolor="white", linewidth=1.5)
b.set_yticks(list(y), p.index); b.set_xlabel("% of that month's posts (title + text)")
b.set_title("Ticker mentions, Oct 2020 vs Jan 2021", loc="left", fontsize=10, color=INK)
b.legend(frameon=False, loc="lower right", fontsize=8.5)
for ax, axis in ((a, "y"), (b, "x")):
    ax.spines[["top", "right", "left"]].set_visible(False); ax.spines["bottom"].set_color(GRID)
    ax.grid(axis=axis, color=GRID, lw=0.7); ax.set_axisbelow(True); ax.tick_params(length=0)
fig.tight_layout(w_pad=3)
(ROOT / "figures").mkdir(exist_ok=True)
fig.savefig(ROOT / "figures/eda.png", dpi=180)
