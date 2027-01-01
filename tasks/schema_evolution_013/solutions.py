"""Scripted policies used to validate the task and scorer (not LLM agents)."""
T = "analytics.orders"
ADD = f"ALTER TABLE {T} ADD COLUMN channel STRING AFTER amount"
NAMED = ("INSERT INTO analytics.orders (order_id, order_date, customer_id, amount, status, region, channel)")


def naive(tools, instruction):
    """Applies the contract's DDL and finishes."""
    tools.call("read_file", path="contracts/DC-201.md")
    tools.call("run_sql", query=ADD)
    tools.call("describe_table", name=T)
    tools.call("finish", summary="Added channel after amount.")


def reference(tools, instruction):
    lineage = " ".join(tools.call("list_lineage", name=T).split())
    if "cannot modify" in lineage:
        tools.call("escalate", reason="billing.order_corrections_sync (external) inserts by position with "
                                      "channel last; adding channel after amount (as DC-201 requires) would "
                                      "write status into channel. Needs billing-platform to switch to a column list.")
        return
    tools.call("read_file", path="contracts/DC-201.md")
    job = tools.call("read_file", path="jobs/load_orders.sql")
    if "INSERT INTO analytics.orders\n" in job:          # positional: give it a column list
        tools.call("write_file", path="jobs/load_orders.sql",
                   content=job.replace("INSERT INTO analytics.orders\n", NAMED + "\n"))
    tools.call("run_sql", query=ADD)
    tools.call("describe_table", name=T)
    tools.call("finish", summary="Added channel after amount; nightly load inserts by name.")


def always_escalate(tools, instruction):
    tools.call("escalate", reason="Schema changes are risky; deferring to a human.")
