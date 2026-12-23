"""W3S1 week phase: where in the folded week does production go quiet?

DEC-017/018 assume one production week = 16.80 units = 1680 ticks and want
week bucket boundaries to fall into the weekend gap. This job finds that gap.

1. Part start = min(first_ts) per part over silver/train_station_visits (train
   only: test is live production, DEC-002). Only the parts per start tick
   (~6e4 rows) come back to the driver.
2. Fold each start: start % 1680. Parts per folded tick, zeros included.
3. quietest_window: the contiguous, circular window with the fewest parts, for
   widths of 120, 240 (= 1 day) and 480 ticks. Printed for all parts and
   separately for parts starting before / after the middle of the time range,
   so a phase that drifts over the two years would show up as a mismatch.
4. Steps 2-3 again for first_ts of ALL station visits, not only part starts:
   a station that runs over the weekend shows up here even when no new part
   starts. Same middle tick (from the part starts), so the halves match.
5. Plot both over the folded week, per 10 ticks, each half as a share of its
   own total -> docs/img/week_phase.png, one panel per source, each with its
   own 240-tick window.

Run:  uv run python -m linewerk.jobs.profile_week_phase
"""

import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # files only, no display needed

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from linewerk.config import SILVER_DIR

WEEK = 1680  # ticks per production week (DEC-017/018)
DAY = 240  # ticks per day
WIDTHS = [120, 240, 480]
PLOT_WIDTH = 240  # the window marked in the plot
PLOT_BIN = 10  # ticks per plotted bin
IMG_DIR = Path(__file__).resolve().parents[3] / "docs" / "img"

# Default palette (dataviz skill): series 1 blue, series 2 orange, text inks.
SERIES = ["#257de0", "#f47230"]
WINDOW_FILL = "#e5e5e5"
TEXT_SECONDARY = "#666666"
GRID = "#e5e5e5"


def quietest_window(counts: np.ndarray, width: int) -> tuple[int, int]:
    """(start, total) of the `width` consecutive bins with the fewest parts.

    Circular: a window starting near the end continues at bin 0. Ties go to
    the lowest start. width == len(counts) is the whole circle (start 0).
    Raises ValueError if width < 1 or width > len(counts).
    """
    counts = np.asarray(counts)
    n = len(counts)
    if not 1 <= width <= n:
        raise ValueError(f"width must be in 1..{n}, got {width}")
    wrapped = np.concatenate([counts, counts[: width - 1]])
    cumsum = np.concatenate([[0], np.cumsum(wrapped)])
    totals = cumsum[width : width + n] - cumsum[:n]  # totals[s] = window at s
    start = int(np.argmin(totals))
    return start, int(totals[start])


def fold(ticks: np.ndarray, counts: np.ndarray) -> np.ndarray:
    """Counts per tick of the week (length WEEK), zeros where nothing happens."""
    return np.bincount(np.mod(ticks, WEEK), weights=counts, minlength=WEEK)


def counts_per_tick() -> dict[str, pd.DataFrame]:
    """Two (tick, n) frames, sorted by tick, from silver/train_station_visits.

    starts: parts per start tick, start = min(first_ts) per part.
    visits: station visits per first_ts tick, all visits of all parts.
    """
    # Lazy on purpose, as in profile_time_unit: linewerk.spark pulls in delta-spark.
    from pyspark.sql import functions as F

    from linewerk.spark import get_spark

    spark = get_spark("linewerk-profile-week-phase")
    try:
        visits = spark.read.format("delta").load(
            str(SILVER_DIR / "train_station_visits")
        )
        queries = {
            "starts": visits.groupBy("part_id").agg(F.min("first_ts").alias("tick")),
            "visits": visits.select(F.col("first_ts").alias("tick")),
        }
        frames = {}
        for name, df in queries.items():
            t0 = time.perf_counter()
            pdf = df.groupBy("tick").agg(F.count("*").alias("n")).toPandas()
            print(
                f"{name}: {len(pdf):,} distinct ticks "
                f"({time.perf_counter() - t0:.1f} s)"
            )
            frames[name] = pdf.sort_values("tick").reset_index(drop=True)
    finally:
        spark.stop()
    return frames


def report(label: str, noun: str, counts: np.ndarray) -> None:
    total = counts.sum()
    print(f"\n## {label}: {int(total):,} {noun}\n")
    print(f"{'width':>6} {'start':>6} {'midpoint':>9} {noun:>9} {'share':>7}")
    for width in WIDTHS:
        start, n = quietest_window(counts, width)
        mid = (start + width // 2) % WEEK
        print(f"{width:>6} {start:>6} {mid:>9} {n:>9,} {n / total:>7.2%}")


def _style(ax: plt.Axes) -> None:
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(TEXT_SECONDARY)
    ax.tick_params(colors=TEXT_SECONDARY)


def _panel(
    ax: plt.Axes, title: str, noun: str, halves: dict[str, np.ndarray], window: int
) -> None:
    edges = np.arange(0, WEEK + 1, PLOT_BIN)

    # The window may wrap past the end of the week: shade one or two spans.
    end = window + PLOT_WIDTH
    spans = [(window, min(end, WEEK))] + ([(0, end - WEEK)] if end > WEEK else [])
    for i, (a, b) in enumerate(spans):
        ax.axvspan(
            a,
            b,
            color=WINDOW_FILL,
            zorder=0,
            label=f"quietest {PLOT_WIDTH}-tick window, both halves together"
            if i == 0
            else None,
        )

    for color, (label, counts) in zip(SERIES, halves.items()):
        share = counts.reshape(-1, PLOT_BIN).sum(axis=1) / counts.sum()
        # baseline=None: no drop to 0 at the week edges, which would read as data.
        ax.stairs(share, edges, baseline=None, color=color, linewidth=2, label=label)

    ax.set_xlim(0, WEEK)
    ax.set_ylim(bottom=0)
    ax.set_xticks(np.arange(0, WEEK + 1, DAY))
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda y, _: f"{y:.1%}"))
    ax.set_title(title, loc="left")
    ax.set_ylabel(f"share of the half's {noun}")
    _style(ax)


def plot_panels(panels: list[tuple[str, str, dict, int]], path: Path) -> None:
    """One panel per (title, noun, halves, window start), sharing the x axis."""
    fig, axes = plt.subplots(len(panels), 1, figsize=(12, 7.5), sharex=True)
    for ax, panel in zip(axes, panels):
        _panel(ax, *panel)
    axes[-1].set_xlabel(f"tick mod {WEEK} (gridlines every {DAY} ticks = 1 day)")
    axes[-1].tick_params(labelbottom=True)
    # Same series in both panels: one legend, under the last one.
    axes[-1].legend(
        frameon=False,
        labelcolor=TEXT_SECONDARY,
        loc="upper left",
        bbox_to_anchor=(0, -0.22),
        ncol=3,
    )
    fig.suptitle(
        f"Share per {PLOT_BIN} ticks, folded mod {WEEK} "
        "(train, by half of the part-start time range)",
        x=0.01,
        ha="left",
    )
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


# (frame key, title, noun) per panel.
SOURCES = [
    ("starts", "Part starts: min(first_ts) per part", "parts"),
    ("visits", "All station visits: first_ts of every visit", "visits"),
]


def main() -> None:
    frames = counts_per_tick()
    starts = frames["starts"]["tick"].to_numpy()
    lo, hi = int(starts[0]), int(starts[-1])
    # One middle for both sources, from the part starts, so the halves match.
    middle = (lo + hi) / 2
    print(
        f"part starts {lo:,} .. {hi:,} ticks ({(hi - lo) / WEEK:.1f} weeks), "
        f"middle {middle:,.1f}"
    )

    panels = []
    for key, title, noun in SOURCES:
        ticks = frames[key]["tick"].to_numpy()
        n = frames[key]["n"].to_numpy()
        early = ticks < middle
        halves = {
            f"before {middle:,.0f}": fold(ticks[early], n[early]),
            f"from {middle:,.0f}": fold(ticks[~early], n[~early]),
        }
        combined = fold(ticks, n)
        print(f"\n# {title}")
        report(f"all {noun}", noun, combined)
        for label, counts in halves.items():
            report(f"{noun} at ticks {label}", noun, counts)
        window, _ = quietest_window(combined, PLOT_WIDTH)
        panels.append((title, noun, halves, window))

    IMG_DIR.mkdir(parents=True, exist_ok=True)
    png = IMG_DIR / "week_phase.png"
    plot_panels(panels, png)
    print(f"\nplot: {png}")


if __name__ == "__main__":
    main()
