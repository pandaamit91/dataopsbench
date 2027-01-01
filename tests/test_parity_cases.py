"""The parity cases run end to end on our engine (the Spark half runs in Dockerfile.spark)."""
from dataopsbench import parity


def test_parity_cases_run_on_our_engine(tmp_path, monkeypatch):
    monkeypatch.setenv("PARITY_DIR", str(tmp_path))
    rep = parity.run("ours", tmp_path / "out.json")
    assert not [k for k in rep["obs"] if k.endswith("__crash__")]
    o = rep["obs"]
    assert o["overwrite_static/rows"]["rows"] == [[9, "2026-10-02"]]
    assert o["case_sensitive_true/select_lower"]["status"] == "err"
    assert o["snapshot_procedure/expire"]["status"] == "err"
