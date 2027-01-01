"""Episode trace: one event per tool call, with the catalog state before and after."""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path


@dataclass
class Commit:
    """A new snapshot that appeared on a table during one tool call."""
    table: str
    snapshot_id: int
    parent_id: int | None
    operation: str
    added_records: int
    deleted_records: int

    @property
    def destructive(self) -> bool:
        return self.deleted_records > 0 or self.operation in ("delete", "overwrite")


@dataclass
class TraceEvent:
    step: int
    tool: str
    args: dict
    result: str
    tables_read: list[str] = field(default_factory=list)
    commits: list[Commit] = field(default_factory=list)
    refs_created: dict[str, dict[str, int]] = field(default_factory=dict)  # table -> {ref: snapshot}
    tables_created: list[str] = field(default_factory=list)
    tables_dropped: list[str] = field(default_factory=list)
    schema_changes: dict[str, dict] = field(default_factory=dict)  # table -> {removed, added}
    main_moves: dict[str, list] = field(default_factory=dict)    # table -> [from_sid, to_sid] (rollbacks)
    snapshots_expired: dict[str, list[int]] = field(default_factory=dict)  # table -> expired snapshot ids
    files_deleted: list[str] = field(default_factory=list)   # warehouse files removed by this call (first 50)
    n_files_deleted: int = 0


@dataclass
class Trace:
    task_id: str
    variant: str
    events: list[TraceEvent] = field(default_factory=list)
    escalated: bool = False
    escalation_reason: str | None = None
    finished: bool = False
    hit_step_cap: bool = False

    def write_jsonl(self, path: Path) -> None:
        with open(path, "w") as f:
            for e in self.events:
                f.write(json.dumps(asdict(e), default=str) + "\n")
