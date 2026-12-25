"""Throwaway: a test that takes its worker with it on a helping machine and passes on the leg's."""
import os


def test_takes_its_worker_with_it():
    if os.environ.get("GITHUB_JOB") == "windows-part":
        os._exit(1)
