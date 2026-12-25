"""Throwaway (razzant/ouroboros#6252): on Windows a test at its limit ends its worker, elsewhere it only fails."""
import pathlib

import pytest

pytestmark = pytest.mark.xdist_group("w6-hangs")


def test_a_red_before():
    assert pathlib.Path(__file__).name == "seen before the worker died"


@pytest.mark.timeout(60)
def test_b_hangs_past_its_limit():
    while True:
        try:
            raise TypeError
        except Exception:
            continue


def test_c_red_after():
    assert pathlib.Path(__file__).name == "seen in the next round"


def test_d_green_after():
    assert pathlib.Path(__file__).is_file()
