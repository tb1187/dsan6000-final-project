"""Bar chart race of cumulative WSB ticker mentions, one trading session at a time.

Reads data/panel.parquet (src/prices_join.py) and writes figures/bar_race.mp4, a 1080p
video for slides. Bars glide between ranks rather than jumping, and the last frame is held
so the final standings can be read.

Mentions are attributed to trading sessions (4:00 pm ET close to close). During the source
gaps (no comments 11-31 Jan 2021, no submissions 30-31 Mar 2021) the counts only include
what exists, and an on-screen note says so.

Usage:  uv run python src/bar_race.py [--seconds 30] [--top 10] [--window 0]
        --window N  ranks mentions over the last N sessions instead of cumulatively
"""
import argparse
from pathlib import Path

import imageio_ffmpeg
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.animation import FFMpegWriter
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parents[1]
BLUE, ORANGE, INK, MUTED, GRID = "#2a78d6", "#eb6834", "#0b0b0b", "#52514e", "#e1e0d9"
HIGHLIGHT = {"GME": ORANGE}
# Tickers without Yahoo prices that are real (delisted or renamed) companies, not words
# that happened to match a symbol (ROPE, MEME, WEED, ...). Only these join the race.
DELISTED = {"NKLA", "APHA", "RIDE", "BBBY", "SOS", "ZOM", "TWTR", "GNUS", "EXPR", "LAZR",
            "SPAQ", "HCAC", "XSPA", "IDEX", "SDC", "LAC", "SPWR"}
GAPS = [("2021-01-11", "2021-02-01", "Comments for 11–31 Jan 2021 are missing from the source archive"),
        ("2021-03-30", "2021-04-01", "Submissions for 30–31 Mar 2021 are missing from the source archive")]
FPS, HOLD_SECONDS, EASE = 30, 2.5, 0.25


def series(window):
    p = pd.read_parquet(ROOT / "data/panel.parquet")
    p = p[(p.has_price | p.ticker.isin(DELISTED)) & ~(p.partial_window & (p.session > "2021-06-01"))]
    wide = p.pivot_table(index="session", columns="ticker", values="mentions", aggfunc="sum", fill_value=0)
    return wide.rolling(window, min_periods=1).sum() if window else wide.cumsum()


def human(x, _=None):
    return f"{x / 1e6:.1f}M" if x >= 1e6 else f"{x / 1e3:.0f}K" if x >= 1e3 else f"{x:.0f}"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seconds", type=float, default=30, help="total length, including the final hold")
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--window", type=int, default=0, help="rolling window in sessions (0 = cumulative)")
    ap.add_argument("--out", default=str(ROOT / "figures/bar_race.mp4"))
    a = ap.parse_args()

    vals = series(a.window)
    sessions, tickers = vals.index, vals.columns.to_numpy()
    V = vals.to_numpy(dtype=float)
    # Rank 0 = largest. Ties broken by ticker order so ranks are stable.
    R = (-V).argsort(axis=1, kind="stable").argsort(axis=1, kind="stable").astype(float)

    run_frames = int((a.seconds - HOLD_SECONDS) * FPS)
    hold_frames = int(HOLD_SECONDS * FPS)
    pos = np.linspace(0, len(sessions) - 1, run_frames)

    plt.rcParams.update({"font.size": 15, "font.family": "DejaVu Sans"})
    fig = plt.figure(figsize=(16, 9), dpi=120)
    ax = fig.add_axes([0.09, 0.08, 0.84, 0.72])
    kind = f"last {a.window} sessions" if a.window else "cumulative"
    fig.text(0.09, 0.93, "Which stocks is r/wallstreetbets talking about?", fontsize=28, weight="bold", color=INK)
    fig.text(0.09, 0.885, f"Ticker mentions in posts and comments ({kind}), July 2020 – June 2021",
             fontsize=17, color=MUTED)
    fig.text(0.09, 0.025, "Source: Arctic Shift Reddit archive, processed with Spark on AWS. "
             "Mentions are cashtags or capitalised ticker symbols.", fontsize=11, color=MUTED)
    date_txt = fig.text(0.93, 0.12, "", fontsize=40, weight="bold", color=MUTED, ha="right", alpha=0.85)
    gap_txt = fig.text(0.93, 0.085, "", fontsize=13, color=ORANGE, ha="right")

    y_smooth = R[0].copy()

    def draw(f):
        nonlocal y_smooth
        x = min(f, run_frames - 1)
        i = int(np.floor(pos[x])); j = min(i + 1, len(sessions) - 1); t = pos[x] - i
        v = V[i] * (1 - t) + V[j] * t
        target = R[i] * (1 - t) + R[j] * t
        y_smooth = y_smooth + EASE * (target - y_smooth) if f else target.copy()

        ax.clear()
        show = np.where(y_smooth < a.top + 0.5)[0]
        show = show[np.argsort(y_smooth[show])]
        xmax = max(v[show].max(), 1) * 1.15
        for k in show:
            y, val, tk = y_smooth[k], v[k], tickers[k]
            # Fade out as a bar slides below the last slot, instead of hanging under the axes.
            alpha = float(np.clip((a.top - 0.4 - y) / 0.6, 0, 1))
            if alpha == 0:
                continue
            ax.barh(y, val, height=0.78, color=HIGHLIGHT.get(tk, BLUE), alpha=alpha, zorder=2)
            ax.text(-xmax * 0.008, y, tk, ha="right", va="center", fontsize=17, weight="bold", color=INK, alpha=alpha)
            ax.text(val + xmax * 0.008, y, f"{val:,.0f}", ha="left", va="center", fontsize=14, color=MUTED, alpha=alpha)
        ax.set_ylim(a.top - 0.4, -0.6)
        ax.set_xlim(0, xmax)
        ax.set_yticks([])
        ax.xaxis.set_major_formatter(FuncFormatter(human))
        ax.xaxis.tick_top()
        ax.tick_params(axis="x", colors=MUTED, labelsize=13, length=0)
        ax.grid(axis="x", color=GRID, lw=1, zorder=0)
        for s in ("top", "right", "bottom"):
            ax.spines[s].set_visible(False)
        ax.spines["left"].set_color(MUTED)

        day = sessions[i] if t < 0.5 else sessions[j]
        date_txt.set_text(day.strftime("%b %d, %Y"))
        gap_txt.set_text(next((msg for lo, hi, msg in GAPS if pd.Timestamp(lo) <= day <= pd.Timestamp(hi)), ""))

    plt.rcParams["animation.ffmpeg_path"] = imageio_ffmpeg.get_ffmpeg_exe()
    writer = FFMpegWriter(fps=FPS, codec="libx264", bitrate=6000,
                          extra_args=["-pix_fmt", "yuv420p", "-movflags", "+faststart"])
    total = run_frames + hold_frames
    with writer.saving(fig, a.out, dpi=120):
        for f in range(total):
            draw(f)
            writer.grab_frame()
            if f % (FPS * 5) == 0:
                print(f"frame {f}/{total}", flush=True)
    print(f"wrote {a.out}: {total / FPS:.1f}s, {len(sessions)} sessions, {len(tickers)} tickers")


if __name__ == "__main__":
    main()
