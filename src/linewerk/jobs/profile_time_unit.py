"""W1S4 time-unit profiling: is there a production rhythm, and how long is one unit?

1. Per split (train_date, test_date): parts per start bin at the timestamp
   resolution (0.01), one Spark pass each; prints no_timestamp_parts per split.
   Both files share one time axis, so their histograms are summed per bin;
   that equals the histogram of the union, without a third pass.
2. Autocorrelation of the parts-per-bin series (numpy) for lags 0 to
   MAX_LAG time units; prints the lag of the highest peak after the initial decay.
3. Saves two plots to docs/img/.

Run:  uv run python -m linewerk.jobs.profile_time_unit [--sample]
      --sample reads data/sample/<stem>_100k.csv (first 100k rows of each file).
"""

import argparse
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # files only, no display needed

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from linewerk.config import DATA_DIR, RAW_DIR

SPLITS = ["train_date.csv", "test_date.csv"]
SAMPLE_DIR = DATA_DIR / "sample"
IMG_DIR = Path(__file__).resolve().parents[3] / "docs" / "img"
BIN_WIDTH = 0.01  # the resolution of the timestamps
MAX_LAG = 5.0  # time units
SMOOTH = 0.2  # time units; moving-average width used to locate the peak
PLOT_SPAN = 100.0  # time units shown in the parts-per-bin plot

# Default palette (dataviz skill): series 1 blue, text inks, light surface.
SERIES = "#257de0"
MARKER = "#191919"
TEXT_SECONDARY = "#666666"
GRID = "#e5e5e5"


def csv_path(csv_name: str, sample: bool) -> Path:
    return (
        SAMPLE_DIR / f"{Path(csv_name).stem}_100k.csv" if sample else RAW_DIR / csv_name
    )


def split_histograms(sample: bool) -> pd.DataFrame:
    """Histogram per split, summed per bin into one dense-free pandas frame."""
    # Lazy on purpose, as in profile_time: linewerk.spark pulls in delta-spark.
    from linewerk.ingest.schema import schema_for_file
    from linewerk.quality.time_unit import part_start_histogram
    from linewerk.spark import get_spark

    spark = get_spark("linewerk-profile-time-unit")
    try:
        frames = []
        print("\n## Parts without any timestamp\n")
        for name in SPLITS:
            path = csv_path(name, sample)
            df = spark.read.csv(str(path), header=True, schema=schema_for_file(path))
            t0 = time.perf_counter()
            histogram, no_ts = part_start_histogram(df, BIN_WIDTH)
            pdf = histogram.toPandas()
            seconds = time.perf_counter() - t0
            print(
                f"{path.name}: no_timestamp_parts {no_ts:,}, "
                f"parts in histogram {int(pdf['parts'].sum()):,}, "
                f"bins {len(pdf):,} ({seconds:.1f} s)"
            )
            frames.append(pdf)
    finally:
        spark.stop()

    combined = pd.concat(frames).groupby("bin", as_index=False)["parts"].sum()
    combined["bin_start"] = combined["bin"] * BIN_WIDTH
    return combined.sort_values("bin").reset_index(drop=True)


def dense_series(hist: pd.DataFrame) -> np.ndarray:
    """Parts per bin for every bin from the first to the last, 0 where empty."""
    first = int(hist["bin"].iloc[0])
    series = np.zeros(int(hist["bin"].iloc[-1]) - first + 1)
    series[hist["bin"].to_numpy() - first] = hist["parts"].to_numpy()
    return series


def autocorrelation(x: np.ndarray, max_lag: int) -> np.ndarray:
    """acf[k] for k = 0..max_lag, normalised so acf[0] = 1 (FFT, zero-padded)."""
    x = x - x.mean()
    n = len(x)
    size = 1 << (2 * n - 1).bit_length()  # >= 2n - 1: no circular wrap-around
    spectrum = np.fft.rfft(x, size)
    acov = np.fft.irfft(spectrum * np.conj(spectrum), size)[: max_lag + 1]
    return acov / acov[0]


def highest_peak(acf: np.ndarray, window: int) -> tuple[int, int]:
    """(peak lag, decay end) in bins: the highest point after the initial decay.

    acf falls from acf[0] = 1, and at 0.01 resolution that fall is full of
    small wiggles that would outrank any real peak. So acf is smoothed with a
    centred moving average of `window` bins, the decay ends at the smoothed
    curve's first local minimum, and the peak is the smoothed maximum after it
    (edges, where the average is incomplete, are left out). Raises ValueError
    if the smoothed curve never turns up, i.e. there is no peak in range.
    """
    smooth = np.convolve(acf, np.ones(window) / window, mode="same")
    half = window // 2
    k = np.arange(half + 1, len(acf) - half - 1)
    minima = k[(smooth[k] < smooth[k - 1]) & (smooth[k] <= smooth[k + 1])]
    if not minima.size:
        raise ValueError("ACF decays over the whole lag range: no peak to report")
    decay_end = int(minima[0])
    after = np.arange(decay_end, len(acf) - half)
    return int(after[np.argmax(smooth[after])]), decay_end


def _style(ax: plt.Axes) -> None:
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(TEXT_SECONDARY)
    ax.tick_params(colors=TEXT_SECONDARY)


def plot_parts_per_bin(series: np.ndarray, t0: float, path: Path) -> None:
    n = round(PLOT_SPAN / BIN_WIDTH)
    t = t0 + np.arange(min(n, len(series))) * BIN_WIDTH
    fig, ax = plt.subplots(figsize=(12, 4))
    ax.plot(t, series[: len(t)], color=SERIES, linewidth=1)
    ax.set_title(
        f"Parts starting per {BIN_WIDTH} time units, first {PLOT_SPAN:g} units (train + test)",
        loc="left",
    )
    ax.set_xlabel("start time (anonymised units)")
    ax.set_ylabel("parts")
    _style(ax)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def plot_autocorrelation(acf: np.ndarray, peak: int, path: Path) -> None:
    lags = np.arange(len(acf)) * BIN_WIDTH
    fig, ax = plt.subplots(figsize=(12, 4))
    ax.plot(lags, acf, color=SERIES, linewidth=1.5)
    ax.axhline(0, color=TEXT_SECONDARY, linewidth=0.8)
    ax.set_xlim(0, MAX_LAG)
    ax.scatter([lags[peak]], [acf[peak]], s=40, color=MARKER, zorder=3)
    ax.annotate(
        f"peak at {lags[peak]:.2f}",
        (lags[peak], acf[peak]),
        xytext=(0, 10),
        textcoords="offset points",
        ha="center",
        color=MARKER,
        fontsize=9,
    )
    ax.set_title(
        f"Autocorrelation of parts per bin, lags 0-{MAX_LAG:g} time units "
        "(highest peak marked)",
        loc="left",
    )
    ax.set_xlabel("lag (anonymised time units)")
    ax.set_ylabel("autocorrelation")
    _style(ax)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def main(sample: bool) -> None:
    hist = split_histograms(sample)
    series = dense_series(hist)
    t0 = float(hist["bin_start"].iloc[0])
    print(
        f"\ncombined: {int(series.sum()):,} parts over {len(series):,} bins "
        f"({t0:.2f} .. {float(hist['bin_start'].iloc[-1]):.2f})"
    )

    max_lag = min(round(MAX_LAG / BIN_WIDTH), len(series) - 1)
    acf = autocorrelation(series, max_lag)
    peak, decay_end = highest_peak(acf, round(SMOOTH / BIN_WIDTH) + 1)

    print(f"\n## Highest autocorrelation peak (lags 0-{max_lag * BIN_WIDTH:g} units)\n")
    print(f"initial decay ends at lag {decay_end * BIN_WIDTH:.2f}")
    print(f"highest peak: lag {peak * BIN_WIDTH:.2f} time units (acf {acf[peak]:.3f})")

    IMG_DIR.mkdir(parents=True, exist_ok=True)
    suffix = "_sample" if sample else ""
    parts_png = IMG_DIR / f"time_unit_parts_per_bin{suffix}.png"
    acf_png = IMG_DIR / f"time_unit_autocorrelation{suffix}.png"
    plot_parts_per_bin(series, t0, parts_png)
    plot_autocorrelation(acf, peak, acf_png)
    print(f"\nplots: {parts_png}, {acf_png}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sample", action="store_true", help="use the 100k-row sample")
    main(sample=parser.parse_args().sample)
