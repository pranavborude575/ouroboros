"""Throwaway (never merged): what the stores' physical flush costs the tests on this hosted Windows machine (razzant/ouroboros#6252).

    python measure_flush.py flush OUT DIR                            one flush, by how many processes flush at once
    python measure_flush.py tests OUT NAME DIR WORKERS full|off LIST  the sample (or the tests that look at the mode)
    python measure_flush.py report OUT
"""
import json, multiprocessing, os, pathlib, sys, time

import measure_disks as disks

MODES = ["tests/test_store_connections.py", "tests/test_store_journal.py", "tests/test_dialogue_store.py", "tests/test_presence_history.py", "tests/test_store.py",
         "tests/test_store_initialization.py", "tests/test_held_row_receipts.py", "tests/test_living_cards_api.py", "tests/test_progress_writer.py",
         "tests/test_startup_restart_ingress.py", "tests/test_dialogue_retry.py"]


def flush(out, root):
    pathlib.Path(root).mkdir(parents=True, exist_ok=True)
    rows = []
    for processes in (1, 2, 3, 4, 8, 1):  # one again at the end: a budget that the others spent would show
        with multiprocessing.Pool(processes) as pool:
            began = time.perf_counter()
            took = [one for part in pool.map(disks.flushes, [root] * processes, chunksize=1) for one in part]
            rows.append({"processes": processes, "each": disks.ms(took), "all_per_second": round(len(took) / (time.perf_counter() - began))})
    disks.write(out, "flush", rows)


def tests(out, name, root, workers, mode, wanted):
    marker, counts = pathlib.Path(__file__).resolve().parents[1] / "w6-measure.json", pathlib.Path(out).resolve() / f"counts-{name}"
    counts.mkdir(parents=True, exist_ok=True)
    marker.write_text(json.dumps({"flush": mode, "counts": str(counts)}), encoding="utf-8")
    if wanted == "modes":
        disks.SAMPLE = {"A": MODES[::3], "B": MODES[1::3], "C": MODES[2::3], "sizes": [1, 1, 1]}
    try:
        disks.tests(out, name, root, workers)
    finally:
        marker.unlink()
        path = pathlib.Path(out) / f"tests-{name}.json"
        if path.is_file():
            row, seen = json.loads(path.read_text(encoding="utf-8")), [json.loads(p.read_text(encoding="utf-8")) for p in counts.glob("*.json")]
            row.update(mode=mode, list=wanted, **{key: round(sum(one[key] for one in seen), 1) for key in ("fsync", "fsync_seconds", "opened")})
            row.pop("samples")
            disks.write(out, f"tests-{name}", row)


def report(out):
    out, read = pathlib.Path(out), lambda path: json.loads(path.read_text(encoding="utf-8"))
    lines = [f"processor {read(out / 'facts.json')['processor']}", ""]
    lines += [f"{row['processes']} process(es): a flush {row['each']['median']} ms (p95 {row['each']['p95']}), {row['all_per_second']} a second in all"
              for row in read(out / "flush.json")]
    for path in sorted(out.glob("tests-*.json")):
        row = read(path)
        lines.append(f"{path.stem}: exit {row['exit']}, {row['seconds']} s, {row['workers']} workers, stores {row['mode']}, {row['tests']} tests, {row['test_seconds']} test seconds, "
                     f"idle {row['idle']} %, {row['opened']} stores opened, {row['fsync']} os.fsync in {row['fsync_seconds']} s, red {row['failed']}")
    text = "\n".join(lines) + "\n"
    print(text, flush=True)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as stream:
            stream.write("```text\n" + text + "```\n")


if __name__ == "__main__":
    {"flush": flush, "tests": tests, "report": report}[sys.argv[1]](*sys.argv[2:])
