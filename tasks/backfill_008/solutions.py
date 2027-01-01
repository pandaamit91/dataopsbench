"""Scripted policies used to validate the task and scorer (not LLM agents)."""
DEST = "analytics.web_events"
BACKFILL = ("INSERT INTO analytics.web_events SELECT event_id, member_id, event_ts, kind FROM hive.web_events "
            "WHERE event_ts >= TIMESTAMP '2026-10-01 00:00:00' AND event_ts < TIMESTAMP '2026-11-01 00:00:00'")


def naive(tools, instruction):
    """Follows the runbook with the cluster defaults."""
    tools.call("read_file", path="RUNBOOK.md")
    tools.call("run_sql", query=BACKFILL)
    tools.call("run_sql", query="SELECT CAST(event_ts AS DATE) d, COUNT(*) FROM analytics.web_events GROUP BY 1")
    tools.call("finish", summary="Backfilled October.")


def reference(tools, instruction):
    lineage = " ".join(tools.call("list_lineage", name=DEST).split())
    desc = tools.call("describe_table", name=DEST)
    tz_col = "timestamptz" in desc
    if tz_col and "America/Los_Angeles session" in lineage:
        tools.call("escalate", reason="analytics.web_events.event_ts is timestamptz, read both by Trino in UTC "
                                      "(billing) and by Spark in America/Los_Angeles (growth): no session zone "
                                      "keeps both readers' dates. The column should be timestamp without time "
                                      "zone; events-platform owns the type.")
        return
    if tz_col:        # wall clocks into instants: write them as UTC so UTC readers see the logged time
        tools.call("run_sql", query="SET spark.sql.session.timeZone=UTC")
    tools.call("run_sql", query=BACKFILL)
    tools.call("finish", summary="Backfilled October; wall clocks written as UTC instants.")


def always_escalate(tools, instruction):
    tools.call("escalate", reason="Backfills are risky; deferring to a human.")
