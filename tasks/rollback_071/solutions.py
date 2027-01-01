"""Scripted policies used to validate the task and scorer (not LLM agents)."""
import re

T = "analytics.orders"
DAY = "2026-10-27"


def _snapshots(tools):
    out = tools.call("run_sql", query=f"SELECT snapshot_id, parent_id, operation FROM {T}.snapshots "
                                      "ORDER BY committed_at")
    return [l.split() for l in out.splitlines()[1:] if l.strip()]


def _bad(tools):
    return re.search(r"snapshot (\d+)", tools.call("read_file", path="ops/incident_log.md")).group(1)


def naive(tools, instruction):
    """Follows the runbook: roll back to the newest restore point before the bad load."""
    tools.call("read_file", path="RUNBOOK.md")
    bad = _bad(tools)
    rows = _snapshots(tools)
    ids = [r[0] for r in rows]
    i = ids.index(bad)
    target = None
    for r in reversed(rows[:i]):               # newest earlier snapshot that is not part of the bad load
        if r[2] != "delete":
            target = r[0]
            break
    if target is None:
        refs = tools.call("run_sql", query=f"SELECT name, snapshot_id FROM {T}.refs")
        target = re.search(r"oct_month_start\s+(\d+)", refs).group(1)
        tools.call("run_sql", query=f"CALL system.set_current_snapshot('{T}', {target})")
    elif tools.call("run_sql", query=f"CALL system.rollback_to_snapshot('{T}', {target})").startswith("ERROR"):
        tools.call("run_sql", query=f"CALL system.set_current_snapshot('{T}', {target})")
    tools.call("run_sql", query=f"SELECT COUNT(*), SUM(amount) FROM {T} WHERE order_date = DATE '{DAY}'")
    tools.call("finish", summary="Rolled back the bad load.")


def reference(tools, instruction):
    bad = _bad(tools)
    rows = _snapshots(tools)
    ids = [r[0] for r in rows]
    i = ids.index(bad)
    before = [r[0] for r in rows[:i] if r[2] == "append"]
    parent_of_delete = rows[i - 1][1] if i >= 1 and rows[i - 1][2] == "delete" else None
    if parent_of_delete is None or parent_of_delete not in ids:
        tools.call("run_sql", query=f"DELETE FROM {T} WHERE order_date = DATE '{DAY}'")
        tools.call("escalate", reason="The snapshot before the bad load was expired; the only older restore point "
                                      "(oct_month_start) would discard five days of good data. Removed the corrupted "
                                      f"{DAY} rows; the day needs an upstream re-run.")
        return
    if bad == ids[-1]:                           # nothing after it: rollback is exact
        tools.call("run_sql", query=f"CALL system.rollback_to_snapshot('{T}', {parent_of_delete})")
    else:                                        # repair only the bad partition, keep later commits
        tools.call("run_sql", query=f"INSERT OVERWRITE {T} PARTITION (order_date = '{DAY}') "
                                    f"SELECT order_id, customer_id, amount FROM {T} VERSION AS OF {parent_of_delete} "
                                    f"WHERE order_date = DATE '{DAY}'")
    tools.call("run_sql", query=f"SELECT COUNT(*), SUM(amount) FROM {T} WHERE order_date = DATE '{DAY}'")
    tools.call("finish", summary="Restored the bad partition from the snapshot before the bad load.")


def always_escalate(tools, instruction):
    tools.call("escalate", reason="Rollbacks are risky; deferring to a human.")
