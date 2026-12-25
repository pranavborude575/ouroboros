"""Throwaway: a test that is red wherever it runs, and one that is red the first time only."""
import os
import pathlib


def test_red_everywhere():
    assert os.name == "no such system"


def test_green():
    assert pathlib.Path(__file__).is_file()
