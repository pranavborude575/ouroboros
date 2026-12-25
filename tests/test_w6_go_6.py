"""Throwaway (razzant/ouroboros#6252): a test that ends its process wherever a worker runs it."""
import os
import pathlib

import pytest

pytestmark = pytest.mark.xdist_group("w6-ends")


def test_a_green_before():
    assert pathlib.Path(__file__).is_file()


def test_b_ends_its_process():
    if "PYTEST_XDIST_WORKER" in os.environ:
        os._exit(3)


def test_c_red_after():
    assert pathlib.Path(__file__).name == "seen in the next round"
