import numpy as np
import pytest

from linewerk.jobs.profile_week_phase import WEEK, fold, quietest_window


def test_quietest_window_inside_the_range():
    counts = np.array([5, 4, 0, 1, 0, 6, 7])

    assert quietest_window(counts, 3) == (2, 1)


def test_quietest_window_wraps_from_the_end_to_zero():
    # bins 6, 0, 1 hold 1 + 0 + 1; every window that does not wrap holds more.
    counts = np.array([0, 1, 5, 5, 5, 5, 1])

    assert quietest_window(counts, 3) == (6, 2)


def test_quietest_window_tie_goes_to_the_lowest_start():
    assert quietest_window(np.array([3, 0, 3, 0, 3]), 1) == (1, 0)


def test_quietest_window_width_one_and_whole_circle():
    counts = np.array([4, 2, 9])

    assert quietest_window(counts, 1) == (1, 2)
    assert quietest_window(counts, 3) == (0, 15)


@pytest.mark.parametrize("width", [0, -1, 4])
def test_quietest_window_rejects_invalid_widths(width):
    with pytest.raises(ValueError, match="width must be in 1..3"):
        quietest_window(np.array([1, 2, 3]), width)


def test_fold_keeps_empty_ticks_and_wraps_negative_starts():
    counts = fold(np.array([0, WEEK + 1, 2 * WEEK + 1, -1]), np.array([2, 1, 3, 4]))

    assert len(counts) == WEEK
    assert counts[0] == 2
    assert counts[1] == 4
    assert counts[WEEK - 1] == 4
    assert counts.sum() == 10
