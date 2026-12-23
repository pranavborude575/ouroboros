"""Throwaway, never merged: resident memory of every process of the test tree and the machine's free memory, every 5 s."""
import json
import os
import pathlib
import time

PAGE = os.sysconf("SC_PAGE_SIZE")
out = pathlib.Path("/tmp/w6-memory")
out.mkdir(parents=True, exist_ok=True)
names = {}


def label(pid, comm):
    try:
        argv = pathlib.Path(f"/proc/{pid}/cmdline").read_bytes().decode("utf-8", "replace").split("\0")
    except OSError:
        return comm
    line = " ".join(argv)
    if "exec(eval(sys.stdin.readline()))" in line:
        return "worker"
    if "--ci-evidence-dir" in argv and "pytest" in argv:
        return "controller " + argv[argv.index("--ci-evidence-dir") + 1].rsplit("/", 1)[-1]
    return comm + ": " + line[:110]


with open(out / "sampler.jsonl", "w", encoding="utf-8", buffering=1) as f:
    while True:
        rows = []
        for entry in os.scandir("/proc"):
            if not entry.name.isdigit():
                continue
            pid = int(entry.name)
            try:
                size = int(pathlib.Path(f"/proc/{pid}/statm").read_text().split()[1]) * PAGE
                if size < 15_000_000:
                    continue
                stat = pathlib.Path(f"/proc/{pid}/stat").read_text()
                comm, rest = stat[stat.index("(") + 1:stat.rindex(")")], stat[stat.rindex(")") + 2:].split()
                key = (pid, rest[19])  # with its start time, so that a reused id is read again
                if key not in names:
                    names[key] = label(pid, comm)
                rows.append([pid, int(rest[1]), size >> 20, names[key]])
            except (OSError, ValueError, IndexError):
                continue
        free = {}
        for line in pathlib.Path("/proc/meminfo").read_text().splitlines():
            name, value = line.split(":", 1)
            if name in ("MemAvailable", "MemFree", "Cached", "Shmem", "Slab", "SwapFree", "AnonPages"):
                free[name] = int(value.split()[0]) >> 10
        f.write(json.dumps({"t": round(time.time(), 1), "free": free, "procs": rows}) + "\n")
        time.sleep(5)
