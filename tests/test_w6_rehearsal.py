"""Throwaway: a test that is red wherever it runs."""
import os
import pathlib


def test_red_everywhere():
    assert os.name == "no such system"


def test_green():
    assert pathlib.Path(__file__).is_file()
