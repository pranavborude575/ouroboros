"""Throwaway measurement (never merged): the same tests with their files on each disk of this hosted Windows machine.

    python measure_disks.py facts OUT                      the machine
    python measure_disks.py disk OUT NAME DIR              flushes, commits and small files on one disk
    python measure_disks.py tests OUT NAME DIR WORKERS     the sample of tests/ with TEMP on DIR
    python measure_disks.py report OUT                     the table
"""
import json, multiprocessing, os, pathlib, platform, shutil, sqlite3, statistics, subprocess, sys, threading, time

SAMPLE = json.loads(pathlib.Path(__file__).with_name("measure_disks.json").read_text(encoding="utf-8"))


def ms(values):
    values = sorted(values)
    return {"median": round(1000 * statistics.median(values), 3), "p95": round(1000 * values[int(len(values) * .95) - 1], 3),
            "mean": round(1000 * statistics.fmean(values), 3)}


def flushes(root, n=250):
    times = []
    with open(pathlib.Path(root) / f"flush-{os.getpid()}.bin", "wb", buffering=0) as stream:
        stream.write(b"\0" * 1_048_576)
        os.fsync(stream.fileno())
        for index in range(n):
            stream.seek(index % 256 * 4096)
            stream.write(os.urandom(4096))
            began = time.perf_counter()
            os.fsync(stream.fileno())
            times.append(time.perf_counter() - began)
    return times


def commits(root, journal="PERSIST", n=150):
    times, path = [], pathlib.Path(root) / f"store-{journal}-{os.getpid()}.sqlite"
    db = sqlite3.connect(path, isolation_level=None)
    db.execute(f"PRAGMA journal_mode={journal}")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)")
    for _ in range(n):
        began = time.perf_counter()
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT INTO t (body) VALUES (?)", ("x" * 400,))
        db.execute("COMMIT")
        times.append(time.perf_counter() - began)
    db.close()
    return times


def persist(root):
    return commits(root, "PERSIST")


def wal(root):
    return commits(root, "WAL")


def files(root, n=600):
    times, folder = [], pathlib.Path(root) / f"files-{os.getpid()}"
    folder.mkdir()
    for index in range(n):
        began = time.perf_counter()
        path = folder / f"{index}.txt"
        path.write_bytes(b"x" * 200)
        path.unlink()
        times.append(time.perf_counter() - began)
    return times


def compute(_root, n=12):
    times = []
    for _ in range(n):
        began, total = time.perf_counter(), 0
        for value in range(400_000):
            total += value * value % 7
        times.append(time.perf_counter() - began)
    return times


def write(out, name, value):
    pathlib.Path(out).mkdir(parents=True, exist_ok=True)
    (pathlib.Path(out) / f"{name}.json").write_text(json.dumps(value, indent=1), encoding="utf-8")
    print(name, json.dumps(value)[:1500], flush=True)


def facts(out):
    query = ("$ProgressPreference='SilentlyContinue'; @{cpu=(Get-CimInstance Win32_Processor | Select-Object Name,Description,NumberOfCores,"
             "NumberOfLogicalProcessors,MaxClockSpeed); disks=(Get-CimInstance Win32_DiskDrive | Select-Object Index,Model,InterfaceType,Size);"
             " physical=(Get-PhysicalDisk | Select-Object DeviceId,FriendlyName,@{n='Bus';e={\"$($_.BusType)\"}},@{n='Media';e={\"$($_.MediaType)\"}},Size);"
             " volumes=(Get-Volume | Select-Object DriveLetter,FileSystem,Size,SizeRemaining);"
             " memory=(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory;"
             " defender=(Get-MpPreference | Select-Object DisableRealtimeMonitoring,ExclusionPath)} | ConvertTo-Json -Depth 4 -Compress")
    said = subprocess.run(["pwsh", "-NoProfile", "-Command", query], capture_output=True, encoding="utf-8", errors="replace", timeout=240)
    try:
        found = json.loads(said.stdout)
    except ValueError:
        found = {"error": (said.stdout + said.stderr)[-1500:]}
    write(out, "facts", {"processor": platform.processor(), "image": os.environ.get("ImageVersion"), "sqlite": sqlite3.sqlite_version, **found})


def disk(out, name, root):
    pathlib.Path(root).mkdir(parents=True, exist_ok=True)
    result = {}
    for label, work in (("flush", flushes), ("commit_persist", persist), ("commit_wal", wal), ("file", files), ("compute", compute)):
        result[label] = {"alone": ms(work(root))}
        with multiprocessing.Pool(4) as pool:
            result[label]["four"] = ms([took for part in pool.map(work, [root] * 4) for took in part])
    write(out, f"disk-{name}", result)


def tests(out, name, root, workers):
    import psutil

    root, evidence = pathlib.Path(root), pathlib.Path(out).resolve() / f"tests-{name}"
    root.mkdir(parents=True, exist_ok=True)
    modules = [module for stratum in ("A", "B", "C") for module in SAMPLE[stratum]]
    env = {**os.environ, "TEMP": str(root), "TMP": str(root), "OUROBOROS_PREFLIGHT_TEST_WORKERS": str(workers)}
    samples, done = [], threading.Event()
    free = shutil.disk_usage(root).free

    def watch():
        before = psutil.disk_io_counters(perdisk=True)
        psutil.cpu_times_percent()
        while not done.wait(5):
            cpu, now = psutil.cpu_times_percent(), psutil.disk_io_counters(perdisk=True)
            samples.append({"user": cpu.user, "system": cpu.system, "idle": cpu.idle, "memory": psutil.virtual_memory().percent,
                            "used_gib": round((free - shutil.disk_usage(root).free) / 2**30, 2),
                            "disks": {key: [now[key].write_count - before[key].write_count, now[key].write_time - before[key].write_time,
                                            now[key].write_bytes - before[key].write_bytes, now[key].read_count - before[key].read_count]
                                      for key in now if key in before}})
            before = now

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    began = time.monotonic()
    code = subprocess.run([sys.executable, "scripts/run_tests.py", "--lane-pass", "parallel", *modules, "-q", "--tb=short",
                           f"--ci-evidence-dir={evidence}"], env=env, timeout=2400).returncode
    took = time.monotonic() - began
    done.set()
    watcher.join(10)
    per, count, failed = {}, 0, []
    for line in (evidence / "events.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row.get("event") == "report" and not row.get("is_subtest"):
            module = row["nodeid"].split("::")[0]
            per[module] = per.get(module, 0) + (row.get("duration_seconds") or 0)
            count += row.get("phase") == "call"
            if row.get("outcome") == "failed":
                failed.append(row["nodeid"])
    mean = lambda key: round(statistics.fmean(row[key] for row in samples), 1) if samples else None  # noqa: E731
    estimate = sum(sum(per.get(m, 0) for m in SAMPLE[s]) / len(SAMPLE[s]) * size for s, size in zip("ABC", SAMPLE["sizes"]))
    write(out, f"tests-{name}", {"exit": code, "seconds": round(took), "workers": int(workers), "tests": count, "failed": failed[:20],
                                 "test_seconds": round(sum(per.values())), "whole_estimate": round(estimate), "user": mean("user"), "system": mean("system"),
                                 "idle": mean("idle"), "memory_peak": max((row["memory"] for row in samples), default=None),
                                 "used_gib_peak": max((row["used_gib"] for row in samples), default=None),
                                 "modules": {m: round(t, 2) for m, t in per.items()}, "samples": samples})


def report(out):
    out, lines = pathlib.Path(out), []
    read = lambda path: json.loads(path.read_text(encoding="utf-8"))  # noqa: E731
    if (out / "facts.json").is_file():
        found = read(out / "facts.json")
        lines += [f"processor {found['processor']} image {found['image']}", json.dumps(found.get("physical")), ""]
    for path in sorted(out.glob("disk-*.json")):
        row = read(path)
        lines.append(path.stem + "  " + "  ".join(f"{key} {row[key]['alone']['median']}/{row[key]['four']['median']} ms" for key in row))
    for path in sorted(out.glob("tests-*.json")):
        row = read(path)
        lines.append(f"{path.stem}  exit {row['exit']}  {row['seconds']} s  {row['tests']} tests  test seconds {row['test_seconds']}  strata estimate "
                     f"{row['whole_estimate']}  user {row['user']} system {row['system']} idle {row['idle']}  memory {row['memory_peak']} "
                     f"disk used {row['used_gib_peak']} GiB  failed {len(row['failed'])} {row['failed'][:3]}")
    text = "\n".join(lines) + "\n"
    print(text, flush=True)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as stream:
            stream.write("```text\n" + text + "```\n")


if __name__ == "__main__":
    {"facts": facts, "disk": disk, "tests": tests, "report": report}[sys.argv[1]](*sys.argv[2:])
