"""Throwaway, never merged (#6078): the commit gate of an install over a change of its update path, the whole suite.

    python w6/gate.py <the install's checkout> <out folder>
"""
import json
import os
import pathlib
import sys
import time

install, out = pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2]).resolve()
out.mkdir(parents=True, exist_ok=True)
os.chdir(install)
sys.path.insert(0, str(install))
from types import SimpleNamespace  # noqa: E402

from ouroboros import preflight_receipts  # noqa: E402
from ouroboros.preflight_runner import PRE_COMMIT_PHASE, run_hermetic_pytest  # noqa: E402

assert pathlib.Path(sys.modules["ouroboros"].__file__).is_relative_to(install)
with open(install / "supervisor/update_merge.py", "a", encoding="utf-8") as stream:  # its own change: the gate then asks for the whole suite
    stream.write("\n# A change of the update path (experiment of #6078).\n")
preflight_receipts.capture_executing_source_baseline()
data = pathlib.Path(os.environ["OUROBOROS_DATA_DIR"])
data.mkdir(parents=True, exist_ok=True)
ctx = SimpleNamespace(repo_dir=install, drive_root=data, task_id="w6", task_metadata={"budget_drive_root": str(data)},
                      emit_progress_fn=lambda text: print("===", text, flush=True))
began = time.time()
# As a reviewed commit calls it (ouroboros/tools/review_helpers.py).
verdict = run_hermetic_pytest(install, phase=PRE_COMMIT_PHASE, selected=True, max_output=60_000, ctx=ctx)
said = "ACCEPTED" if verdict is None else verdict
said += "\n" + json.dumps(getattr(ctx, "_preflight_test_disclosure", None) or {}, default=str)[:6000]
(out / "gate.json").write_text(json.dumps({"seconds": round(time.time() - began), "began": began, "accepted": verdict is None,
                                           "verdict": said}, indent=1), encoding="utf-8")
print(f"\n=== GATE after {(time.time() - began) / 60:.0f} min: {said[:9000]}", flush=True)
