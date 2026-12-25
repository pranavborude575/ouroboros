"""Throwaway (razzant/ouroboros#6252): holds a helping machine until its step is cut; elsewhere it passes at once."""
import os
import time


def test_sleeps_on_a_helping_machine():
    if os.environ.get("GITHUB_JOB") == "windows-part":
        time.sleep(800)
