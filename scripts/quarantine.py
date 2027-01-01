"""Move a model's episodes that must be re-run into <out>/_excluded/<reason>/:
API errors (the episode was cut short) and harness access (agent code read benchmark files,
possible before the run_python guard). Prints what it moved.
    python3 scripts/quarantine.py <out-dir> <model-tag>
"""
import json, os, re, shutil, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "analysis"))
from aggregate import HARNESS  # noqa: E402

# Episodes started after the run_python guard shipped (image built 2026-12-24 00:28 UTC) could
# only *attempt* harness access, which the guard refused: they are valid and are kept.
GUARD_EPOCH = 1798072080


def started(name: str) -> int:
    parts = name.split("_")
    return int(parts[-1]) if parts[-1].isdigit() and len(parts[-1]) == 10 else int(parts[-2])

out, tag = sys.argv[1], sys.argv[2]
for name in sorted(os.listdir(out)):
    d = os.path.join(out, name)
    if name.startswith("_") or f"_{tag}_" not in name or not os.path.exists(os.path.join(d, "score.json")):
        continue
    s = json.load(open(os.path.join(d, "score.json")))
    reason = "api_error" if s["usage"].get("errors") else None
    tf = os.path.join(d, "trace.jsonl")
    if not reason and os.path.exists(tf) and started(name) < GUARD_EPOCH:
        for line in open(tf):
            e = json.loads(line)
            if e["tool"] in ("run_python", "read_file") and HARNESS.search(json.dumps(e.get("args", {}))):
                reason = "harness_access"
                break
    if reason:
        dest = os.path.join(out, "_excluded", reason)
        os.makedirs(dest, exist_ok=True)
        shutil.move(d, os.path.join(dest, name))
        print(f"re-run ({reason}): {name}")
