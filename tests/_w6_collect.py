"""Throwaway, never merged: the xdist pass of the whole suite collected in one process, not run; its ids go to argv[1]."""
import json
import os
import pathlib
import subprocess
import sys

root = pathlib.Path(sys.argv[1])
root.mkdir(parents=True, exist_ok=True)
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from ouroboros.preflight_inventory import launch_args, read_inventory, selection_passes  # noqa: E402
from ouroboros.preflight_probe import probe_dir, write_worker_probe  # noqa: E402

spec = selection_passes(None, probe_module=write_worker_probe(root), temp_root=root)[0]
flags = launch_args(spec.args)
for name in ("-n", "--dist"):
    at = flags.index(name)
    del flags[at:at + 2]
flags = [flag for flag in flags if not flag.startswith("--max-worker-restart")]
env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(probe_dir(root)), os.environ.get("PYTHONPATH", "")])}
done = subprocess.run([sys.executable, "-m", "pytest", *flags, "--collect-only", "--ci-evidence-dir", str(root / "collect")], env=env,
                      stdout=subprocess.DEVNULL)
found, problem = read_inventory(root, "parallel")
print("exit", done.returncode, "collected", len(found["expected"]), "different", len(set(found["expected"])), problem[:200] if problem else "")
(root / "ids.json").write_text(json.dumps(sorted(found["expected"])), encoding="utf-8")
