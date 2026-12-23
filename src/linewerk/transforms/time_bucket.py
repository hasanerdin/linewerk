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
