"""Production week buckets for SPC (DEC-017, DEC-018, DEC-028)."""

from pyspark.sql import Column
from pyspark.sql import functions as F

TICKS_PER_WEEK = 1680  # one production week = 16.80 units (DEC-017/018)
WEEK_BOUNDARY = 1060  # tick of the folded week where a new week starts (DEC-028)
# Shift so that tick WEEK_BOUNDARY (mod TICKS_PER_WEEK) lands on a multiple of the week.
WEEK_OFFSET = TICKS_PER_WEEK - WEEK_BOUNDARY  # 620


def week_id(ts: Column) -> Column:
    """Production week of a tick (DEC-028).

    week_id = floor((ts + 620) / 1680): a week starts at every tick that is
    1060 mod 1680, just before production restarts after the weekend gap.
    Week 0 is the partial week before the first boundary. Null ts gives null.
    Returns int like the other silver keys: floor leaves no fraction to lose.
    """
    # floor, not integer `div`: div truncates toward zero, which would put
    # ticks just below -620 into week 0 instead of week -1.
    return F.floor((ts + WEEK_OFFSET) / TICKS_PER_WEEK).cast("int")


def week_rows(first_ts: int, last_ts: int) -> list[tuple[int, int, int]]:
    """Return (week_id, start_ts, end_ts) for every week covering first_ts..last_ts.

    Pure Python, reads no data. Intervals are half-open [start_ts, end_ts), so
    consecutive weeks touch without overlap: week w starts at w * 1680 - 620
    and ends where week w + 1 starts. Week 0 is [-620, 1060). The week of
    each tick follows the same formula as week_id. Raises ValueError if
    last_ts < first_ts.
    """
    if last_ts < first_ts:
        raise ValueError(f"last_ts {last_ts} is before first_ts {first_ts}")
    # Python // is floor division, like F.floor in week_id.
    first_week = (first_ts + WEEK_OFFSET) // TICKS_PER_WEEK
    last_week = (last_ts + WEEK_OFFSET) // TICKS_PER_WEEK
    return [
        (w, w * TICKS_PER_WEEK - WEEK_OFFSET, (w + 1) * TICKS_PER_WEEK - WEEK_OFFSET)
        for w in range(first_week, last_week + 1)
    ]
